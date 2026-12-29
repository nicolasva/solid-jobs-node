'use strict';

const { InvalidJobError } = require('../errors');
const { Executor } = require('../executor');
const { backoff, errorClass, errorMessage, finalFailure, retryAllowed, retryDecision } = require('../failure_policy');
const { emit, workerAttributes } = require('../instrumentation');
const { sleep } = require('../utilities');
const { LeaseKeeper } = require('./lease_keeper');
const { SolidEngineError } = require('./solid_engine');

const IDLE_MS = 20;

// Claim, execute and settle loop for the channels of a backend that is not Redis (SolidEngine). It owns its connection.
// Nothing that the engine or the network answers to a correct request ends it.
class Worker {
  /**
   * @param channels  `[[name, weight], ...]`
   * @param leases    `{ hold(worker, claim), release(worker), close() }` keeps the lease of the running job
   */
  constructor(config, { backendName, channels, processorId = 0, leases = null }) {
    this.config = config;
    this.backend = config.buildBackend(backendName);
    this.channels = channels.flatMap(([name, weight]) => Array(weight).fill(name));
    this.processorId = processorId;
    this.executor = new Executor(config);
    this.leases = leases || new LeaseKeeper(this.backend, config.logger);
    this.cursor = 0;
    this.claimFailures = 0;
    this.processed = 0;
    this.failed = 0;
    this.job = null; // the envelope of the job in progress, null between two jobs
    this.quiet = false;
    this.stopping = false;
  }

  // control: `{ drain(): string[] }` returning pending commands ("quiet", "stop")
  async run(control) {
    try {
      for (;;) {
        for (const command of control.drain()) {
          if (command === 'quiet') this.quiet = true;
          else if (command === 'stop') this.stopping = true;
        }
        if (this.stopping) break;
        const claim = this.quiet ? null : await this.nextClaim();
        if (claim) {
          // Also during a stop: to give it back would cost the job one of its attempts.
          this.job = claim.envelope;
          await this.perform(claim);
          this.job = null;
          continue;
        }
        this.leases.release(this);
        await sleep(this.quiet ? 50 : IDLE_MS);
      }
    } finally {
      this.leases.release(this);
      this.leases.close();
      this.backend.close();
      this.config.close();
    }
    return { processed: this.processed, failed: this.failed };
  }

  // Each channel has its turn, as often as its weight says.
  async nextClaim() {
    try {
      let claim = null;
      for (let turn = 0; turn < this.channels.length && !claim; turn += 1) {
        claim = await this.backend.claim(this.channels[this.cursor % this.channels.length]);
        this.cursor += 1;
      }
      this.claimFailures = 0;
      return claim;
    } catch (error) {
      if (!(error instanceof SolidEngineError)) throw error;
      this.claimFailures += 1;
      if (this.claimFailures % 100 === 1) {
        this.config.logger.warn(`SolidJobs backend claim failed, retrying: ${error.name}: ${error.message}`);
      }
      await sleep(100);
      return null;
    }
  }

  async perform(claim) {
    const { envelope } = claim;
    const attributes = {
      reservation_id: String(claim.reservationId), attempt: claim.attempt, ...workerAttributes(this.processorId),
    };
    this.leases.hold(this, claim);
    if (!envelope) {
      await this.refuse(claim, attributes);
      return;
    }
    emit(this.config, 'reserved', envelope, attributes);
    emit(this.config, 'started', envelope, attributes);
    const started = performance.now();
    try {
      await this.executor.execute(envelope);
    } catch (error) {
      this.failed += 1;
      const details = { ...attributes, error_class: errorClass(error), error_message: errorMessage(error) };
      emit(this.config, 'failed', envelope, { ...details, duration: (performance.now() - started) / 1000 });
      await this.handleFailure(claim, error, details);
      return;
    }
    emit(this.config, 'completed', envelope, { ...attributes, duration: (performance.now() - started) / 1000 });
    if (await this.settle(claim, () => this.backend.ack(claim))) {
      this.processed += 1;
      emit(this.config, 'acknowledged', envelope, attributes);
    }
  }

  // Mirrors FailurePolicy. The engine cannot store a changed job: its attempts count as the failures, and `retry_within`
  // starts when the job is created.
  async handleFailure(claim, error, details) {
    const { envelope, attempt } = claim;
    if (retryAllowed(this.config, envelope, attempt, envelope.created_ms ?? Date.now())) {
      const decision = await retryDecision(this.config, envelope, attempt, error);
      if (decision !== 'drop' && decision !== 'archive') {
        const delay = decision ?? backoff(this.config, attempt);
        if (await this.settle(claim, () => this.backend.retryJob(claim, { delay }))) {
          emit(this.config, 'retry_scheduled', envelope, details);
        }
        return;
      }
    } else await finalFailure(this.config, envelope, error);
    if (await this.settle(claim, () => this.backend.failJob(claim))) emit(this.config, 'dead', envelope, details);
  }

  // A job of another program: its payload is not one of ours.
  async refuse(claim, attributes) {
    this.failed += 1;
    const error = new InvalidJobError('its payload is not a SolidJobs envelope');
    this.config.logger.error(`SolidJobs cannot run job ${claim.id}: ${error.message}; the engine keeps it as dead`);
    if (await this.settle(claim, () => this.backend.failJob(claim))) {
      emit(this.config, 'dead', { id: claim.id }, { ...attributes, error_class: error.name, error_message: error.message });
    }
  }

  // Resolves to true when the engine has confirmed it. Otherwise the lease expires, and the job is delivered again.
  async settle(claim, write) {
    try {
      await write();
      return true;
    } catch (error) {
      if (!(error instanceof SolidEngineError)) throw error;
      this.config.logger.warn(error.code === 'stale_reservation'
        ? `Claim fencing rejected stale settlement: ${claim.id}`
        : `SolidJobs settlement failed, job ${claim.id} will be delivered again: ${error.name}: ${error.message}`);
      return false;
    }
  }
}

module.exports = { Worker };
