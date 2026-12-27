'use strict';

const { SolidEngineConnectionError } = require('./solid_engine');
const { sleep } = require('../utilities');

const RETRY_MS = 1000;
const NOTICE_MS = 100; // how long the news that a job has ended may take

// Extends the leases of the jobs that are running, so that the engine does not give them to another worker. In a server
// it lives in the main thread: a job that computes without a pause blocks the event loop of its own thread, and the
// timers with it.
class LeaseKeeper {
  constructor(backend, logger) {
    this.backend = backend;
    this.logger = logger;
    this.interval = backend.leaseMs / 3;
    this.held = new Map();
    this.timer = null;
    this.closed = false;
  }

  // One lease per holder: the next job of a worker replaces the one before.
  hold(holder, lease) {
    this.held.set(holder, lease);
    if (!this.timer && !this.closed) this.schedule(this.interval);
  }

  release(holder) {
    this.held.delete(holder);
  }

  close() {
    this.closed = true;
    this.held.clear();
    clearTimeout(this.timer);
  }

  schedule(delay) {
    this.timer = setTimeout(async () => {
      const reached = await this.extendAll();
      this.timer = null;
      if (this.held.size > 0 && !this.closed) this.schedule(reached ? this.interval : Math.min(RETRY_MS, this.interval));
    }, delay);
    this.timer.unref();
  }

  // Resolves to false when the engine did not answer: it is asked again soon, as long as a lease can still be alive.
  async extendAll() {
    for (const [holder, lease] of [...this.held]) {
      if (this.held.get(holder) !== lease) continue;
      try {
        await this.backend.extendLease(lease);
      } catch (error) {
        if (error instanceof SolidEngineConnectionError) return false;
        await sleep(NOTICE_MS);
        if (this.held.get(holder) !== lease) continue; // the job had ended
        this.held.delete(holder);
        this.logger.warn(`SolidJobs lost the lease of job ${lease.id}, another worker may run it too: ${error.message}`);
      }
    }
    return true;
  }
}

module.exports = { LeaseKeeper };
