'use strict';

const keyspace = require('./keyspace');
const publicationBarrier = require('./publication_barrier');
const { emit } = require('./instrumentation');
const { jobText } = require('./json_text');
const { errorClass, errorMessage, realtimeMilliseconds } = require('./utilities');

// What FailurePolicy writes into the job.
const OUTCOME = ['channel', 'exception_message', 'exception_type', 'first_failed_ms', 'last_failed_ms', 'failure_count'];

function resolveTask(payload) {
  try {
    return require('./task').resolveTask(payload.task);
  } catch {
    return null;
  }
}

// The code of the application cannot end the decision: the job would run again, or never be stored.
async function guarded(config, payload, name, callback) {
  try {
    return await callback();
  } catch (error) {
    config.logger.error(`SolidJobs: ${name} of ${payload.task} failed for job ${payload.id}: ${errorClass(error)}: ${errorMessage(error)}`);
    return null;
  }
}

// The delay in seconds, 'drop' or 'archive' if the task decides, otherwise null.
async function retryDecision(config, payload, failureCount, error) {
  const task = resolveTask(payload);
  if (!task) return null;
  const value = await guarded(config, payload, 'retryDelay', () => task.retryDelay(failureCount, error, payload));
  if (value === 'drop' || value === 'archive') return value;
  if (typeof value !== 'number') return null;
  if (Number.isFinite(value)) return value;
  // Redis refuses NaN, and an infinite delay never ends.
  config.logger.warn(`SolidJobs: ${payload.task} returned the retry delay ${value}; the default delay is used`);
  return null;
}

async function finalFailure(config, payload, error) {
  const task = resolveTask(payload);
  if (task) await guarded(config, payload, 'afterFinalFailure', () => task.afterFinalFailure(payload, error));
}

function backoff(config, failureCount) {
  const ceiling = Math.min(Number(config.retryBaseDelay) * 2 ** (failureCount - 1), Number(config.retryMaxDelay));
  return ceiling / 2 + (Math.random() * ceiling) / 2;
}

// Another program may have written something else than a number: null then.
function readNumber(value) {
  const number = value !== null && typeof value === 'object' ? NaN : Number(value ?? 0);
  return Number.isFinite(number) ? number : null;
}

function retryAllowed(config, payload, failureCount, sinceMs) {
  const timed = (payload.retry_within ?? null) !== null;
  const since = readNumber(sinceMs);
  const limit = readNumber(timed ? payload.retry_within : payload.max_failures);
  if (limit !== null && !timed) return failureCount <= limit;
  if (limit !== null && since !== null) return (Date.now() - since) / 1000 < limit;
  config.logger.warn(`SolidJobs cannot read the retry options of job ${payload.id}, it is not retried`);
  return false;
}

// Decides retry / drop / archive for a failed envelope. Resolves to the next attempt time (seconds) or null.
class FailurePolicy {
  /**
   * @param settle     repeats the write it is given until Redis has confirmed it (see Engine#settle). The write is the
   *                   same each time, so the job is stored once, and the callbacks of the task are not called again.
   * @param published  the JSON of the job, as it was published
   */
  constructor({ config, payload, published = null, error, telemetryAttributes = {}, settle = (write) => write() }) {
    this.config = config;
    this.payload = payload;
    this.published = published;
    this.error = error;
    this.telemetry = telemetryAttributes;
    this.settle = settle;
  }

  static call(options) {
    return new FailurePolicy(options).run();
  }

  async run() {
    const { config, error } = this;
    const payload = { ...this.payload };
    const now = Date.now() / 1000;
    const nowMs = realtimeMilliseconds();
    const failureCount = (readNumber(payload.failure_count) ?? 0) + 1;
    payload.exception_message = errorMessage(error);
    payload.exception_type = errorClass(error);
    payload.first_failed_ms ??= nowMs;
    payload.last_failed_ms = nowMs;
    payload.failure_count = failureCount;
    if (payload.retry_channel) payload.channel = payload.retry_channel;

    if (retryAllowed(config, payload, failureCount, payload.first_failed_ms)) {
      const decision = await retryDecision(config, payload, failureCount, error);
      if (decision === 'drop') {
        this.emitDead(payload);
        return null;
      }
      if (decision === 'archive') return this.archive(payload, now);
      const nextAttempt = now + (decision !== null ? decision : backoff(config, failureCount));
      const member = this.member(payload);
      await this.write((pool) => pool.idempotentCall('ZADD', keyspace.RETRIES, nextAttempt, member));
      emit(config, 'retry_scheduled', payload, this.attributes());
      config.logger.info(`retry scheduled for ${payload.id}`);
      return nextAttempt;
    }

    await finalFailure(config, payload, error);
    await this.archive(payload, now);
    config.logger.info(`task discarded: ${payload.id}`);
    return null;
  }

  write(command) {
    return this.settle(async () => command(await this.config.connect()));
  }

  // The code of the application can have put something into the job that JSON does not know, or that no worker could read
  // again. The job is then stored as it was published.
  member(payload) {
    try {
      return jobText(payload);
    } catch (error) {
      if (this.published === null) throw error;
      const outcome = OUTCOME.filter((key) => key in payload).map((key) => [key, payload[key]]);
      return JSON.stringify({ ...publicationBarrier.strip(JSON.parse(this.published)), ...Object.fromEntries(outcome) });
    }
  }

  async archive(payload, timestamp) {
    const member = this.member(payload);
    const replies = await this.write((pool) => pool.pipelined((pipeline) => {
      pipeline.idempotentCall('ZADD', keyspace.DISCARDED, timestamp, member);
      pipeline.idempotentCall('ZREMRANGEBYSCORE', keyspace.DISCARDED, '-inf', timestamp - this.config.discardedRetention);
      pipeline.idempotentCall('ZREMRANGEBYRANK', keyspace.DISCARDED, 0, -(this.config.discardedLimit + 1));
    }));
    this.emitDead(payload);
    return replies;
  }

  emitDead(payload) {
    emit(this.config, 'dead', payload, this.attributes());
  }

  attributes() {
    return { ...this.telemetry, error_class: errorClass(this.error), error_message: errorMessage(this.error) };
  }
}

module.exports = { FailurePolicy, backoff, errorClass, errorMessage, finalFailure, retryAllowed, retryDecision };
