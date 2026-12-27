'use strict';

const keyspace = require('./keyspace');
const { emit } = require('./instrumentation');
const { dumpJson, realtimeMilliseconds } = require('./utilities');

function resolveTask(payload) {
  try {
    return require('./task').resolveTask(payload.task);
  } catch {
    return null;
  }
}

const errorClass = (error) => (error && error.constructor && error.constructor.name) || 'Error';
// It is stored in the job, so it has to be valid Unicode, and its text belongs to the application.
function errorMessage(error) {
  try {
    return String(error instanceof Error ? error.message : error).toWellFormed();
  } catch {
    return '(its message cannot be read)';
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

function retryAllowed(payload, failureCount, sinceMs) {
  if (payload.retry_within !== undefined && payload.retry_within !== null) {
    return (Date.now() - Number(sinceMs)) / 1000 < Number(payload.retry_within);
  }
  return failureCount <= Number(payload.max_failures ?? 0);
}

// Decides retry / drop / archive for a failed envelope. Resolves to the next attempt time (seconds) or null.
class FailurePolicy {
  /**
   * @param settle  repeats the write it is given until Redis has confirmed it (see Engine#settle). The write is the
   *                same each time, so the job is stored once, and the callbacks of the task are not called again.
   */
  constructor({ config, payload, error, telemetryAttributes = {}, settle = (write) => write() }) {
    this.config = config;
    this.payload = payload;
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
    const failureCount = Number(payload.failure_count || 0) + 1;
    payload.exception_message = errorMessage(error);
    payload.exception_type = errorClass(error);
    payload.first_failed_ms ??= nowMs;
    payload.last_failed_ms = nowMs;
    payload.failure_count = failureCount;
    if (payload.retry_channel) payload.channel = payload.retry_channel;

    if (retryAllowed(payload, failureCount, payload.first_failed_ms)) {
      const decision = await retryDecision(config, payload, failureCount, error);
      if (decision === 'drop') {
        this.emitDead(payload);
        return null;
      }
      if (decision === 'archive') return this.archive(payload, now);
      const nextAttempt = now + (decision !== null ? decision : backoff(config, failureCount));
      const member = dumpJson(payload);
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

  async archive(payload, timestamp) {
    const member = dumpJson(payload);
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
