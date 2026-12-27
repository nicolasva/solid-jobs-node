'use strict';

const { NotSupported, SolidJobsError } = require('../errors');

const missing = (backend, method) => new SolidJobsError(`${backend.constructor.name} must implement ${method}`);

/**
 * Contract shared by every storage backend. SolidJobs owns the job API; adapters translate these operations to their
 * engine.
 *
 * A claim is whatever `claim(channel)` resolves to: an object with `id`, `channel`, `envelope` and `attempt`. It carries
 * the tokens of the reservation, so `ack` and `retryJob` take the claim and not the id of the job.
 *
 * Delivery is at-least-once on every backend. The other guarantees differ: see `capabilities` and `supports()`. What a
 * backend cannot do rejects with NotSupported.
 */
class Base {
  // Stores one job. Resolves to { id, duplicate }.
  async enqueue() { throw missing(this, 'enqueue'); }

  // Stores a job that becomes ready at `at` (seconds since the epoch).
  async schedule(envelope, at, options = {}) {
    return this.enqueue({ ...envelope, run_at: Number(at) }, options);
  }

  async enqueueMany(envelopes) {
    for (const envelope of envelopes) await this.enqueue(envelope);
    return [];
  }

  // Reserves the next ready job of `channel`, or resolves to null.
  async claim() { throw missing(this, 'claim'); }

  async ack() { throw missing(this, 'ack'); }

  // Gives a claimed job back; it is ready again after `delay` seconds (null: the policy of the backend).
  async retryJob() { throw missing(this, 'retryJob'); }

  // Ends a claimed job for good.
  async failJob() { throw new NotSupported(`${this.constructor.name} cannot fail jobs natively`); }

  async getJob() { throw new NotSupported(`${this.constructor.name} cannot look up jobs by id`); }

  // Takes back the jobs of workers that are gone. Resolves to their number.
  async recover() { return 0; }

  get capabilities() { return []; }

  supports(capability) { return this.capabilities.includes(capability); }

  close() {}
}

module.exports = { Base };
