'use strict';

const { ExecutionHalt } = require('./errors');
const { errorClass, errorMessage } = require('./utilities');

const EVENTS = {
  enqueued: 'job.enqueued',
  reserved: 'job.reserved',
  journaled: 'job.journaled',
  started: 'job.started',
  completed: 'job.completed',
  failed: 'job.failed',
  retry_scheduled: 'job.retry_scheduled',
  acknowledged: 'job.acknowledged',
  crashed: 'job.crashed',
  recovered: 'job.recovered',
  dead: 'job.dead',
  quarantined: 'job.quarantined',
  promotion_blocked: 'job.promotion_blocked',
  degraded: 'worker.degraded',
};

class NullInstrumenter {
  instrument() {
    return null;
  }
}

const report = (config, error) => config.logger.warn(`SolidJobs telemetry failed: ${errorClass(error)}: ${errorMessage(error)}`);

// Publishes a lifecycle event to `config.instrumenter`; telemetry failures never break job processing.
function emit(config, event, envelope, attributes = {}) {
  if (config.instrumenter instanceof NullInstrumenter) return true; // nothing listens: skip building the payload
  try {
    const job = typeof envelope === 'string' ? JSON.parse(envelope) : envelope;
    const payload = {
      job_id: job.id,
      queue: job.channel,
      job_class: job.task,
      node_id: config.identity,
      ...attributes,
    };
    const clean = Object.fromEntries(Object.entries(payload).filter(([, value]) => value !== null && value !== undefined));
    const result = config.instrumenter.instrument(EVENTS[event], clean);
    if (result && typeof result.catch === 'function') result.catch((error) => report(config, error));
    return true;
  } catch (error) {
    if (error instanceof ExecutionHalt) throw error;
    report(config, error);
    return false;
  }
}

const workerAttributes = (processorId) => (processorId === null || processorId === undefined
  ? {} : { worker_id: processorId, thread_id: processorId });

module.exports = { EVENTS, NullInstrumenter, emit, workerAttributes };
