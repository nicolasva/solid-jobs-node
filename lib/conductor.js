'use strict';

const path = require('node:path');
const { Worker } = require('node:worker_threads');
const keyspace = require('./keyspace');
const settings = require('./settings');
const claims = require('./claim');
const { LeaseKeeper } = require('./backends/lease_keeper');
const { Blueprint, redisAddress } = require('./blueprint');
const { ConfigurationError, SolidJobsError, RedisError } = require('./errors');
const liveness = require('./heartbeat');
const gateway = require('./gateway');
const { emit, workerAttributes } = require('./instrumentation');
const recovery = require('./recovery');
const { Timer } = require('./timer');
const { errorClass, errorMessage, errorText, parseObject, readable, sleep } = require('./utilities');
const { WarmIPCGateway } = require('./warm_ipc');

const STOP_GRACE = 5.0;
const STARTUP_TIMEOUT_MS = 30_000;
const RESTART_BACKOFF_MS = [100, 500, 2000, 5000];
const STEADY_MS = 10_000; // a part that has worked so long is started again without a longer pause than the first one
const WORKER_FILE = path.join(__dirname, 'worker.js');

const describe = (error) => ({ errorClass: errorClass(error), errorMessage: errorMessage(error), text: errorText(error) });
const backoff = (restarts) => RESTART_BACKOFF_MS[Math.min(restarts, RESTART_BACKOFF_MS.length - 1)];

// Resolves to true once `promise` has settled, to false at the deadline (in milliseconds, see performance.now).
async function settledBefore(deadline, promise) {
  let timer;
  const timeout = new Promise((resolve) => {
    timer = setTimeout(resolve, Math.max(deadline - performance.now(), 100), false);
  });
  try {
    return await Promise.race([promise.then(() => true, () => true), timeout]);
  } finally {
    clearTimeout(timer);
  }
}

/**
 * Runs N executor worker threads, a scheduler and a heartbeat for one node, and N worker threads per backend that is not
 * Redis (SolidEngine). Without a channel served by Redis, there is no scheduler, no heartbeat and no Ruby sidecar.
 *
 * Every Redis operation goes through the Ruby solid-redis sidecar over a 0600 Unix socket; each worker thread owns
 * one connection to it. The claim that a worker leaves when it dies (uncaught exception, process.exit in task code) goes
 * back to its channel, or to the discarded tasks after `maxCrashes` returns, then another worker takes its place: the job is
 * replayed, never lost. The scheduler and the heartbeat are started again too. Each part that ends by itself is logged, and
 * announced as worker.degraded.
 */
class Conductor {
  constructor(config, { stopGrace = STOP_GRACE } = {}) {
    this.config = config || settings.config();
    this.stopGrace = stopGrace;
    this.identity = this.config.identity;
    this.startedAt = Date.now() / 1000;
    // The names of the parts that the last stop() could not end. One of them may still be running a job.
    this.abandoned = [];
    this.controlFailed = false;
    this.reset();
  }

  reset() {
    this.started = false;
    this.slots = [];
    this.scheduler = null;
    this.stopScheduler = false;
    this.heartbeat = null;
    this.stopHeartbeat = false;
    this.isQuiet = false;
    this.stopping = false;
    this.work = new Map();
    this.processed = 0;
    this.failed = 0;
    this.restarts = 0;
    this.gateway = null;
    this.keepers = new Map();
  }

  running() {
    return this.started;
  }

  async start() {
    if (this.started) throw new SolidJobsError('Conductor is already running');
    if (this.abandoned.length > 0) {
      throw new SolidJobsError(`Conductor cannot start again: its last stop did not end ${this.abandoned.join(', ')}`);
    }
    try {
      const ready = this.config.redisChannelEntries.length > 0 ? await this.startRedisWorkers() : [];
      ready.push(...this.startBackendWorkers());
      await this.awaitReady(ready);
    } catch (error) {
      await this.abort();
      throw error;
    }
    this.started = true;
    this.superviseSidecars();
    await this.config.fire('startup', this);
    return this;
  }

  async startRedisWorkers() {
    const { config } = this;
    const pool = await config.connect();
    await this.refuseChannelsOfAnotherRedis();
    if (config.warmIpc) this.gateway = new WarmIPCGateway(pool);
    const snapshot = config.snapshot();
    await recovery.call(config, [this.identity], { hostOnly: true }); // what a previous server of this process has left
    await this.startHeartbeat(snapshot);
    const ready = [];
    for (let processorId = 0; processorId < config.concurrency; processorId += 1) {
      ready.push(this.startWorker(this.addSlot(`worker ${processorId}`, snapshot, processorId)));
    }
    this.startScheduler(snapshot);
    return ready;
  }

  // The workers only read the Redis of `redisUrl`. In another one, the jobs of their channels would wait for ever.
  async refuseChannelsOfAnotherRedis() {
    const elsewhere = await this.config.channelsOfAnotherRedis();
    if (elsewhere.length === 0) return;
    const places = elsewhere.map(([channel, name, url]) => `${channel} (backend ${name}, ${url})`).join(', ');
    throw new ConfigurationError(`This server only reads ${redisAddress(this.config.redisUrl)} (redisUrl). The jobs of some of its `
      + `channels are in another Redis, where they would wait for ever: ${places}. Give redisUrl and the backend the same `
      + 'address, or remove the url of the backend, or take these channels out of channels and start a server for that Redis');
  }

  // The channels of each other backend have their own workers, each with its own connection to the engine.
  startBackendWorkers() {
    const { config } = this;
    const ready = [];
    const groups = new Map();
    for (const [channel, weight] of config.engineChannelEntries) {
      const name = config.backendNameFor(channel);
      groups.set(name, [...(groups.get(name) || []), [channel, weight]]);
    }
    const snapshot = config.snapshot();
    for (const [name, channels] of groups) {
      this.keepers.set(name, new LeaseKeeper(config.buildBackend(name), config.logger));
      for (let processorId = 0; processorId < config.concurrency; processorId += 1) {
        ready.push(this.startWorker(this.addSlot(`worker ${name}:${processorId}`, snapshot, processorId, { name, channels })));
      }
    }
    return ready;
  }

  async quiet() {
    if (!this.started) return this;
    for (const slot of this.slots) slot.worker?.postMessage('quiet');
    this.isQuiet = true;
    await this.config.fire('quiet', this);
    return this;
  }

  // All workers get 'stop' at once and have the same time to end: shutdownTimeout for the job in progress, then the
  // grace. One that needs longer is terminated, and its job goes back to its channel, or its lease expires. The heartbeat
  // comes last: without it, another server would take the jobs that still run here. What cannot be ended is `abandoned`.
  async stop() {
    if (!this.started) return [];
    this.stopping = true;
    this.stopScheduler = true;
    for (const slot of this.slots) slot.worker.postMessage('stop');
    const deadline = performance.now() + (this.config.shutdownTimeout + this.stopGrace) * 1000;
    const [results] = await Promise.all([
      Promise.all(this.slots.map((slot) => this.endWorker(slot, deadline))),
      this.scheduler && this.endTask('scheduler', this.scheduler, deadline),
      settledBefore(deadline, this.announceStop()),
    ]);
    // Not while a worker may still run its job: another one would run it at the same time.
    if (this.abandoned.length === 0 && results.some(({ status }) => status !== 'stopped')) await this.giveBackClaims();
    this.stopHeartbeat = true;
    if (this.heartbeat) {
      await this.endTask('heartbeat', this.heartbeat, Math.max(deadline, performance.now() + this.stopGrace * 1000));
    }
    await this.teardown();
    await this.config.fire('shutdown', this);
    return results;
  }

  // The next signal that Node#requestControl has sent to this server, or null.
  async remoteSignal() {
    if (this.config.redisChannelEntries.length === 0) return null;
    const pool = await this.config.connect();
    return pool.call('RPOP', keyspace.nodeSignals(this.identity));
  }

  // remoteSignal for a server that has to survive an outage of Redis: it is reported once, until Redis answers again.
  async nextControlSignal() {
    try {
      const signal = await this.remoteSignal();
      this.controlFailed = false;
      return signal;
    } catch (error) {
      if (!(error instanceof RedisError)) throw error;
      if (!this.controlFailed) this.config.logger.warn(`Redis control signals failed, retrying: ${error.name}: ${error.message}`);
      this.controlFailed = true;
      return null;
    }
  }

  stats() {
    let busy = this.work.size;
    for (const keeper of this.keepers.values()) busy += keeper.held.size;
    return { processed: this.processed, failed: this.failed, restarts: this.restarts, busy };
  }

  // backend: `{ name, channels }` for a worker of another backend than Redis.
  addSlot(name, snapshot, processorId, backend = null) {
    const slot = {
      name, snapshot, processorId, backend, worker: null, exited: null, outcome: null, failure: null, counts: {}, restartCount: 0,
      left: null, // `{ token }`: its worker has ended by itself with this claim in progress, and Redis does not know it yet
    };
    this.slots.push(slot);
    return slot;
  }

  // Resolves once the worker has reported ready (or rejects when it fails to boot).
  startWorker(slot) {
    const { snapshot, processorId, backend } = slot;
    const worker = new Worker(WORKER_FILE, {
      workerData: { snapshot, processorId, backend, warmIpc: Boolean(this.gateway) }, stdout: false, stderr: false,
    });
    slot.worker = worker;
    if (this.gateway) this.gateway.attach(worker);
    slot.outcome = null;
    slot.failure = null;
    slot.exited = new Promise((resolve) => {
      worker.once('exit', (code) => resolve(code));
    });

    const booted = new Promise((resolve, reject) => {
      worker.on('message', (message) => {
        if (message.type === 'ready') resolve();
        else if (message.type === 'failed') {
          slot.failure = message.failure;
          reject(new SolidJobsError(`SolidJobs ${slot.name} failed to boot: ${message.failure.text}`));
        } else this.handleMessage(message, slot);
      });
      worker.once('error', (error) => {
        slot.failure = describe(error);
        slot.outcome = { status: 'crashed', error };
        reject(error);
      });
    });
    booted.catch(() => {});

    worker.once('exit', (code) => {
      const job = slot.failure?.job ?? this.jobOf(slot);
      const { claim_token: token = null } = parseObject(this.work.get(String(processorId)));
      if (backend) this.keepers.get(backend.name)?.release(slot);
      else this.work.delete(String(processorId));
      if (slot.worker !== worker) return;
      // Also while the other workers still start: this one may already have taken a job.
      const unexpected = this.serves(slot);
      if (unexpected && !backend) slot.left = { token };
      if (!slot.outcome) slot.outcome = { status: unexpected ? 'crashed' : 'stopped' };
      if (unexpected) this.scheduleRestart(slot, job, slot.failure ?? { text: `no error, as after process.exit(${code})` });
      else if (slot.failure) this.config.logger.error(`SolidJobs ${slot.name} crashed: ${slot.failure.text}`);
    });
    return booted;
  }

  // The job that a worker had in progress when it has not said so itself, or whose end it had not told yet: it comes back.
  jobOf(slot) {
    if (slot.backend) return this.keepers.get(slot.backend.name)?.held.get(slot);
    return parseObject(this.work.get(String(slot.processorId))).envelope;
  }

  // False once this server stops, also for what is left of an earlier start.
  serves(slot) {
    return !this.stopping && this.slots.includes(slot);
  }

  // A part of this server has ended before the server told it to stop. Another one replaces it after `delay` milliseconds.
  degraded(name, delay, failure, { job = null, processorId = null } = {}) {
    this.restarts += 1;
    const work = job ? ` while it was handling job ${readable(job.id)} (${readable(job.task)})` : '';
    this.config.logger.error(`SolidJobs ${name} has ended by itself${work}, it starts again in ${delay} ms: ${failure.text}`);
    emit(this.config, 'degraded', job ?? {}, {
      component: name, ...workerAttributes(processorId), error_class: failure.errorClass, error_message: failure.errorMessage,
    });
  }

  // Runs a part of this thread until `stopped()`. Each time that it ends before, `work` starts another one.
  async keep(name, stopped, work) {
    for (let restarts = 0; ; restarts += 1) {
      const startedAt = performance.now();
      const failure = await work().then(() => null, describe);
      if (stopped()) {
        if (failure) this.config.logger.error(`SolidJobs ${name} crashed: ${failure.text}`);
        return;
      }
      if (performance.now() - startedAt >= STEADY_MS) restarts = 0;
      const delay = backoff(restarts);
      this.degraded(name, delay, failure ?? { text: 'no error' });
      for (const end = performance.now() + delay; performance.now() < end && !stopped();) await sleep(50);
    }
  }

  scheduleRestart(slot, job, failure) {
    const delay = backoff(slot.restartCount);
    slot.restartCount += 1;
    this.degraded(slot.name, delay, failure, { job, processorId: slot.processorId });
    setTimeout(() => this.restart(slot), delay).unref();
  }

  // An outage of Redis delays it: without Redis, the worker would have nothing to do.
  async restart(slot) {
    while (this.serves(slot) && !(await this.giveBackJobs(slot))) await sleep(1000);
    if (!this.serves(slot)) return;
    let booted;
    try {
      booted = this.startWorker(slot);
    } catch (error) { // no thread is left
      this.scheduleRestart(slot, null, describe(error));
      return;
    }
    booted.then(() => {
      slot.restartCount = 0;
      if (this.isQuiet) slot.worker?.postMessage('quiet');
    }, () => {});
  }

  // What a worker that has ended by itself has left goes back to its channel, and the crash of its job counts, see recovery.js.
  // Resolves to false when Redis does not answer.
  async giveBackJobs(slot) {
    if (!slot.left) return true;
    try {
      await recovery.giveBack(this.config, this.identity, slot.processorId, slot.left.token);
    } catch (error) {
      if (!(error instanceof RedisError)) throw error;
      if (!slot.left.reported) {
        this.config.logger.warn(`SolidJobs could not give back the jobs of ${slot.name}, trying again: ${error.name}: ${error.message}`);
      }
      slot.left.reported = true;
      return false;
    }
    slot.left = null;
    return true;
  }

  // If this process is killed before its jobs have ended, they are not the cause. The job of a worker that has already ended by
  // itself is.
  async announceStop() {
    if (!this.slots.some((slot) => !slot.backend)) return;
    try {
      for (const slot of this.slots) await this.giveBackJobs(slot);
      await claims.stopping(this.config, this.identity, []);
    } catch (error) {
      if (!(error instanceof RedisError)) throw error;
      this.config.logger.warn(`SolidJobs could not tell Redis that this server stops: ${error.name}: ${error.message}`);
    }
  }

  handleMessage(message, slot) {
    if (message.type === 'work') this.work.set(String(message.processorId), message.work);
    else if (message.type === 'done') this.work.delete(String(message.processorId));
    else if (message.type === 'stats') {
      this.processed += message.processed;
      this.failed += message.failed;
    } else if (message.type === 'lease') {
      const keeper = this.keepers.get(slot.backend.name);
      if (message.lease) keeper?.hold(slot, message.lease);
      else keeper?.release(slot);
    } else if (message.type === 'gateway') this.openGateway(message, slot.worker);
    else if (message.type === 'stopped') slot.counts = { processed: message.processed, failed: message.failed };
    else if (message.type === 'crashed') {
      slot.failure = message.failure;
      slot.outcome = { status: 'crashed' };
    }
  }

  // Starts the sidecar of another Redis than the one of this server, once for all workers.
  async openGateway({ id, redisUrl }, worker) {
    const reply = { type: 'gateway', id };
    try {
      reply.socket = await gateway.ensure(redisUrl, this.config.rubyCommand);
    } catch (error) {
      reply.error = error.message;
    }
    worker.postMessage(reply);
  }

  async startHeartbeat(snapshot) {
    const create = () => new liveness.Heartbeat(this.localBlueprint(snapshot), this.identity, this.startedAt, this.config.concurrency);
    let heartbeat = create();
    // Publish liveness before workers/scheduler start, so recovery never treats this node as dead.
    await heartbeat.beat({ quiet: this.isQuiet });
    let nextBeat = performance.now() + liveness.INTERVAL_MS;
    const beat = async () => {
      const work = Object.fromEntries(this.work);
      const { processed, failed } = this;
      this.processed = 0;
      this.failed = 0;
      try {
        await heartbeat.beat({ quiet: this.isQuiet, work, processed, failed });
      } catch (error) {
        // Not counted again when Redis may have counted them already.
        if (!error.outcomeUnknown) {
          this.processed += processed;
          this.failed += failed;
        }
        if (!(error instanceof RedisError)) throw error;
        heartbeat.config.logger.warn(`Redis heartbeat failed, retrying: ${error.name}: ${error.message}`);
      }
    };
    this.heartbeat = this.keep('heartbeat', () => this.stopHeartbeat, async () => {
      heartbeat ??= create();
      try {
        while (!this.stopHeartbeat) {
          await sleep(50);
          if (performance.now() >= nextBeat) {
            await beat();
            nextBeat = performance.now() + liveness.INTERVAL_MS;
          }
        }
        try {
          await beat();
          await heartbeat.cleanup();
        } catch (error) {
          if (!(error instanceof RedisError)) throw error;
          heartbeat.config.logger.warn(`Redis heartbeat cleanup failed: ${error.name}: ${error.message}`);
        }
      } finally {
        heartbeat.config.close();
        heartbeat = null;
      }
    });
  }

  // For the parts that run in this thread. In warm IPC mode every component reuses the single sidecar connection.
  localBlueprint(snapshot) {
    const local = Object.assign(Blueprint.fromSnapshot(snapshot), { logger: this.config.logger, instrumenter: this.config.instrumenter });
    if (this.gateway) {
      local.pool = this.config.pool;
      local.sharedPool = true;
    }
    return local;
  }

  startScheduler(snapshot) {
    const stopped = () => this.stopScheduler;
    this.scheduler = this.keep('scheduler', stopped, async () => new Timer(this.localBlueprint(snapshot)).run(stopped));
  }

  async awaitReady(ready) {
    let timer;
    const timeout = new Promise((_, reject) => {
      timer = setTimeout(() => reject(new SolidJobsError(`SolidJobs workers did not start within ${STARTUP_TIMEOUT_MS / 1000}s`)), STARTUP_TIMEOUT_MS);
    });
    try {
      await Promise.race([Promise.all(ready), timeout]);
    } finally {
      clearTimeout(timer);
    }
  }

  async endWorker(slot, deadline) {
    const { worker } = slot;
    if (!(await settledBefore(deadline, slot.exited))) {
      this.config.logger.error(`SolidJobs ${slot.name} did not stop in time; ending it`);
      if (!(await settledBefore(performance.now() + this.stopGrace * 1000, worker.terminate()))) {
        this.abandon(slot.name);
        return { status: 'abandoned' };
      }
      return { status: 'terminated' };
    }
    return { status: slot.outcome?.status || 'stopped', ...slot.counts };
  }

  async endTask(name, task, deadline) {
    if (!(await settledBefore(deadline, task))) this.abandon(name);
  }

  abandon(name) {
    this.config.logger.error(`SolidJobs ${name} did not stop; abandoning it`);
    this.abandoned.push(name);
  }

  // Requeues the claims of the workers that did not end by themselves.
  async giveBackClaims() {
    if (this.config.redisChannelEntries.length === 0) return;
    try {
      await recovery.call(this.config, [this.identity], { hostOnly: true });
    } catch (error) {
      this.config.logger.warn(`Could not requeue the claims of this node: ${error.message}`);
    }
  }

  // A sidecar that dies is restarted on the same socket path; workers reconnect on their next request.
  superviseSidecars() {
    let failing = false;
    this.sidecarWatch = setInterval(() => {
      gateway.revive().then((revived) => {
        if (revived > 0) this.config.logger.warn(`SolidJobs restarted ${revived} dead Ruby sidecar(s)`);
        if (revived !== null) failing = false;
      }, (error) => {
        if (!failing) this.config.logger.error(`SolidJobs sidecar restart failed, trying again: ${error.message}`);
        failing = true;
      });
    }, 1000);
    this.sidecarWatch.unref();
  }

  async teardown() {
    clearInterval(this.sidecarWatch);
    for (const keeper of this.keepers.values()) {
      keeper.close();
      keeper.backend.close();
    }
    this.config.close();
    this.reset();
  }

  async abort() {
    this.stopping = true;
    this.stopScheduler = true;
    this.stopHeartbeat = true;
    const ends = this.slots.map((slot) => slot.worker?.terminate().catch(() => {}));
    await settledBefore(performance.now() + this.stopGrace * 1000, Promise.all(ends));
    if (this.config.pool) await settledBefore(performance.now() + 2000, this.announceStop());
    await settledBefore(performance.now() + 2000, Promise.all([this.scheduler, this.heartbeat]));
    await this.teardown();
  }
}

module.exports = { Conductor, STOP_GRACE };
