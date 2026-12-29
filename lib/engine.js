'use strict';

const Claim = require('./claim');
const { RedisError, SolidJobsError } = require('./errors');
const { Executor } = require('./executor');
const { FailurePolicy } = require('./failure_policy');
const { emit, workerAttributes } = require('./instrumentation');
const { errorClass, errorMessage, sleep } = require('./utilities');

// An engine that has to end leaves a claim that Redis did not let it settle.
class Unsettled extends SolidJobsError {}

// One executor loop: claim, execute, acknowledge. Runs inside a worker thread (or the main thread in tests).
// Nothing that Redis or the network answers to a correct call ends it.
class Engine {
  /**
   * @param control  `{ drain(): string[] }` returning pending commands ("quiet", "stop")
   * @param report   `(message) => void` forwarding work/done/stats to the heartbeat owner
   */
  constructor(config, { identity = null, processorId = null, report = null } = {}) {
    this.config = config;
    this.claims = new Claim.Claim(config, { identity, processorId });
    // Second slot: a full executor identity of its own (own claimed list, claim entry and fencing tokens), so
    // recovery and fencing are unchanged. At most one extra job is held, and only with reliable fetch.
    this.claimsAlt = config.prefetch && this.claims.claimedKey
      ? new Claim.Claim(config, { identity, processorId: `${processorId}b` }) : null;
    this.executor = new Executor(config);
    this.identity = identity;
    this.processorId = processorId;
    this.report = report;
    this.job = null; // the envelope of the job in progress, null between two jobs
    this.control = null;
    this.quiet = false;
    this.stopping = false;
    this.doneDeferred = false;
    this.ackFailures = 0;
  }

  async run(control) {
    let processed = 0;
    let failed = 0;
    let slot = this.claims;
    let ahead = null;
    this.control = control;
    try {
      for (;;) {
        this.receiveCommands();
        if (this.stopping) break;
        if (this.quiet) {
          await this.flushAck();
          this.flushDone();
          await sleep(50);
          continue;
        }
        let claim;
        if (ahead) {
          claim = await ahead.promise;
          slot = ahead.slot;
          ahead = null;
        } else {
          claim = await this.retrieve(slot);
        }
        if (!claim) {
          this.flushDone();
          // Idle: settle the other slot's deferred ack and poll it next, so it re-adopts any claim it left behind.
          if (this.claimsAlt) {
            await this.flushAck();
            slot = this.otherSlot(slot);
          }
          continue;
        }
        this.receiveCommands();
        if (this.stopping || this.quiet) {
          await this.requeue(claim);
          if (this.stopping) break;
          continue;
        }
        const other = this.otherSlot(slot);
        if (other) {
          // The job before this one has ended, but its claim says so later. If this one ends the server, this has to be clear:
          // not for each job, but for those that come back.
          if (claim.attempt > 1) await this.flushAck();
          ahead = { slot: other, promise: this.retrieve(other, claim.claimToken) };
          ahead.promise.catch(() => {});
          // A synchronous job would block the thread before the reservation is even written; one loop turn lets it go out.
          await new Promise((resolve) => setImmediate(resolve));
        }
        this.job = claim.envelope;
        const [ok, bad] = await this.process(claim);
        this.job = null;
        processed += ok;
        failed += bad;
        if (other) slot = other;
      }
    } finally {
      if (ahead) {
        const leftover = await ahead.promise.catch(() => null);
        if (leftover) await this.requeue(leftover);
      }
      await this.flushAck();
      this.flushDone();
      this.send({ type: 'stats', processed, failed });
      this.config.close();
    }
    return { processed, failed };
  }

  otherSlot(slot) {
    if (!this.claimsAlt) return null;
    return slot === this.claims ? this.claimsAlt : this.claims;
  }

  // Resolves to [processed, failed] deltas.
  async process(claim) {
    const { envelope } = claim;
    this.registerWork(claim, envelope);
    const attributes = this.telemetryAttributes(claim);
    try {
      emit(this.config, 'started', envelope, attributes);
      const started = performance.now();
      try {
        await this.executor.execute(envelope);
      } catch (error) {
        const duration = (performance.now() - started) / 1000;
        emit(this.config, 'failed', envelope, {
          ...attributes, duration, error_class: errorClass(error), error_message: errorMessage(error),
        });
        await FailurePolicy.call({
          config: this.config, payload: envelope, published: claim.payload, error, telemetryAttributes: attributes,
          settle: (write) => this.settle(claim, write),
        });
        await this.complete(claim);
        return [0, 1];
      }
      const duration = (performance.now() - started) / 1000;
      emit(this.config, 'completed', envelope, { ...attributes, duration });
      return [(await this.complete(claim)) ? 1 : 0, 0];
    } catch (error) {
      if (!(error instanceof Unsettled)) throw error;
      return [0, 0]; // reported by settle; the claim stays for Recovery
    } finally {
      this.clearWork();
    }
  }

  async complete(claim) {
    try {
      await claim.claims.deferAck(claim, (acknowledged) => this.acknowledged(claim, acknowledged));
    } catch (error) {
      if (!(error instanceof RedisError)) throw error;
      this.reportUnsettled(claim, error);
      return false;
    }
    return true;
  }

  // Sends the acknowledgements that wait for a next reservation. One that Redis does not confirm stays pending: it is
  // sent again, and its slot reserves no other job meanwhile.
  async flushAck() {
    for (const slot of [this.claims, this.claimsAlt]) {
      if (!slot?.pending) continue;
      const [claim] = slot.pending;
      try {
        await slot.flush();
        this.ackFailures = 0;
      } catch (error) {
        if (!(error instanceof RedisError)) throw error;
        this.ackFailures += 1;
        if (this.stopping || this.ackFailures % 100 === 1) this.reportUnsettled(claim, error);
      }
    }
  }

  // Repeats the write that ends a claim until Redis has confirmed it, and resolves to its result. The job does not run
  // again meanwhile, and the engine takes no other one. Only for writes that are safe to repeat.
  async settle(claim, write) {
    for (let failures = 1; ; failures += 1) {
      try {
        return await write();
      } catch (error) {
        if (!(error instanceof RedisError)) throw error;
        this.receiveCommands();
        if (this.stopping || failures % 100 === 1) this.reportUnsettled(claim, error);
        if (this.stopping) throw new Unsettled();
        await sleep(100);
      }
    }
  }

  reportUnsettled(claim, error) {
    let consequence = 'trying again, the job does not run again meanwhile';
    if (this.stopping) {
      consequence = claim.claimedKey
        ? 'this engine stops, and Recovery gives the job back once this node is gone'
        : 'this engine stops, and the job may be lost (reliableFetch is false)';
    }
    this.config.logger.warn(`SolidJobs could not settle job ${claim.envelope.id}: ${error.name}: ${error.message}; ${consequence}`);
  }

  acknowledged(claim, acknowledged) {
    if (!acknowledged) {
      this.config.logger.warn(`Claim fencing rejected stale completion: ${claim.claimToken}`);
      this.withdrawCrash(claim);
      return;
    }
    emit(this.config, 'acknowledged', claim.envelope, this.telemetryAttributes(claim));
  }

  async requeue(claim) {
    try {
      // Without reliable fetch, Redis knows nothing of the claim: a second RPUSH could store the job twice.
      const requeued = claim.claimedKey ? await this.settle(claim, () => claim.requeue()) : await claim.requeue();
      if (!requeued) {
        this.config.logger.warn(`Claim fencing rejected stale requeue: ${claim.claimToken}`);
        await this.withdrawCrash(claim);
      }
    } catch (error) {
      if (error instanceof Unsettled) return;
      if (!(error instanceof RedisError)) throw error;
      this.config.logger.error(`SolidJobs could not give job ${claim.envelope.id} back to channel ${claim.channel}: `
        + `${error.name}: ${error.message}; it may be lost (reliableFetch is false)`);
    }
  }

  // Without it, the crash counts for some days, see recovery.js.
  async withdrawCrash(claim) {
    try {
      await claim.withdrawCrash();
    } catch (error) {
      if (!(error instanceof RedisError)) throw error;
    }
  }

  async retrieve(slot = this.claims, behind = null) {
    try {
      return await slot.next(behind);
    } catch (error) {
      if (!(error instanceof RedisError)) throw error;
      slot.connectionFailed();
      this.config.logger.warn(`Redis claim failed, retrying: ${error.name}: ${error.message}`);
      await sleep(100);
      return null;
    }
  }

  registerWork(claim, envelope) {
    if (this.identity === null) return;
    const work = JSON.stringify({
      job_id: envelope.id, channel: claim.channel, envelope, started_at: Date.now() / 1000,
      claim_token: claim.claimToken, attempt: claim.attempt,
    });
    this.doneDeferred = false;
    this.send({ type: 'work', processorId: this.processorId, work, jobId: envelope.id });
  }

  // The 'done' notice is deferred: when the next job starts right away its 'work' message replaces the entry, which
  // saves one main-thread message per job. It is flushed whenever the worker goes idle.
  clearWork() {
    if (this.identity !== null) this.doneDeferred = true;
  }

  flushDone() {
    if (!this.doneDeferred) return;
    this.doneDeferred = false;
    this.send({ type: 'done', processorId: this.processorId });
  }

  send(message) {
    if (!this.report) return;
    try {
      this.report(message);
    } catch (error) {
      this.config.logger.debug(`heartbeat message dropped: ${error.message}`);
    }
  }

  receiveCommands() {
    for (const command of this.control.drain()) {
      if (command === 'quiet') this.quiet = true;
      else if (command === 'stop') this.stopping = true;
    }
  }

  telemetryAttributes(claim) {
    return { reservation_id: claim.claimToken, attempt: claim.attempt, ...workerAttributes(this.processorId) };
  }
}

module.exports = { Engine };
