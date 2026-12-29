'use strict';

const crypto = require('node:crypto');
const Lab = require('./lab');
const keyspace = require('./keyspace');
const publicationBarrier = require('./publication_barrier');
const settings = require('./settings');
const { Redis } = require('./backends/redis');
const { InvalidArgumentError, InvalidJobError, RedisError, RedisProtocolError } = require('./errors');
const { emit } = require('./instrumentation');
const { encode, jobText, remember } = require('./json_text');
const { isPlainObject, realtimeMilliseconds, randomHex } = require('./utilities');

const DEFAULT_CHUNK_SIZE = 1000;
const PLANNED_CHUNK_SIZE = 100;

function* chunks(items, size) {
  for (let start = 0; start < items.length; start += size) yield [start, items.slice(start, start + size)];
}

function groupBy(items, keyOf) {
  const groups = new Map();
  for (const item of items) {
    const key = keyOf(item);
    if (!groups.has(key)) groups.set(key, []);
    groups.get(key).push(item);
  }
  return groups;
}

// Returns the first value that is not JSON-native (or has a non-string key), else undefined.
// The scripts of Redis read 1000 levels, of which the job and its list of arguments are two. A deeper job would be lost
// when a worker takes it.
const MAX_NESTING = 998;

function invalidJsonValue(value, depth = 0) {
  if (value === null || ['string', 'boolean'].includes(typeof value)) return undefined;
  if (typeof value === 'number') return Number.isFinite(value) ? undefined : value;
  if (depth > MAX_NESTING) throw new InvalidArgumentError('Task arguments are nested too deeply');
  if (Array.isArray(value)) {
    for (const nested of value) {
      const invalid = invalidJsonValue(nested, depth + 1);
      if (invalid !== undefined) return invalid;
    }
    return undefined;
  }
  if (isPlainObject(value)) {
    for (const nested of Object.values(value)) {
      const invalid = invalidJsonValue(nested, depth + 1);
      if (invalid !== undefined) return invalid;
    }
    return undefined;
  }
  return value === undefined ? 'undefined' : value;
}

const anInteger = (reply) => Number.isInteger(reply);
const anOk = (reply) => reply === 'OK';

// A publication is only acknowledged by replies that fit its commands. Any other one would belong to another request,
// and says nothing about this one. The replies are not quoted: they may be the data of someone else.
function confirmReplies(replies, expected) {
  if (Array.isArray(replies) && replies.length === expected.length && expected.every((fits, index) => fits(replies[index]))) return;
  throw new RedisProtocolError('Redis did not confirm the publication: its replies do not fit the commands', { outcomeUnknown: true });
}

class Publisher {
  constructor(config) {
    this.config = config || settings.config();
  }

  // source: `{ text, original }` of a job that is already stored, see json_text.js.
  async publish(envelope, { source = null } = {}) {
    let normalized = this.normalize(envelope);
    normalized = await this.intercept(normalized);
    if (!normalized) return null;
    this.validateArguments(normalized.arguments);
    if (source) remember(normalized, source);
    const stored = await this.persist([normalized]);
    await this.emitPersisted([normalized], stored);
    return normalized.id;
  }

  async publishMany(envelope) {
    if (!isPlainObject(envelope)) throw new InvalidJobError('Task envelope must be an object');
    const source = { ...envelope };
    const argumentSets = source.arguments;
    delete source.arguments;
    if (!Array.isArray(argumentSets)) throw new InvalidJobError("Task 'arguments' must be an array of argument arrays");
    const runTimes = source.run_at ?? null;
    delete source.run_at;
    if (!(runTimes === null || typeof runTimes === 'number' || Array.isArray(runTimes))) {
      throw new InvalidJobError("Task 'run_at' must be a number or an array");
    }
    if (Array.isArray(runTimes) && runTimes.length !== argumentSets.length) {
      throw new InvalidJobError("Task 'run_at' array must match the number of argument sets");
    }
    const chunkSize = Number(source.chunk_size || (runTimes !== null ? PLANNED_CHUNK_SIZE : DEFAULT_CHUNK_SIZE));
    delete source.chunk_size;
    if (!(chunkSize > 0)) throw new RangeError('chunkSize must be positive');
    const explicitId = source.id;
    delete source.id;
    if (explicitId && argumentSets.length > 1) throw new InvalidJobError('An explicit id is only valid for a single task');

    const template = this.normalize({ ...source, arguments: [] });
    delete template.id;
    const ids = [];
    for (const [offset, chunk] of chunks(argumentSets, chunkSize)) {
      const envelopes = [];
      for (const [index, args] of chunk.entries()) {
        if (!Array.isArray(args)) throw new InvalidJobError("Each task's arguments must be an array");
        const item = { ...template, arguments: [...args], id: explicitId || crypto.randomUUID() };
        if (runTimes !== null) item.run_at = Array.isArray(runTimes) ? runTimes[offset + index] : runTimes;
        const intercepted = await this.intercept(item);
        if (intercepted) {
          this.validateArguments(intercepted.arguments);
          envelopes.push(intercepted);
          ids.push(intercepted.id);
        } else ids.push(null);
      }
      const stored = await this.persist(envelopes);
      await this.emitPersisted(envelopes, stored);
    }
    return ids;
  }

  // Stores the jobs. Returns the barriers that keep them from starting before their events are out, as
  // `{ config, barriers }` for each Redis.
  async persist(envelopes) {
    if (envelopes.length === 0) return [];
    const mode = Lab.mode();
    if (mode === 'capture') {
      for (const envelope of envelopes) Lab.capturedFor(envelope.task).push(envelope);
      return [];
    }
    if (mode === 'execute') {
      for (const envelope of envelopes) await Lab.execute(envelope);
      return [];
    }
    if (!this.config.routed()) return [{ config: this.config, barriers: await this.persistRedis(envelopes) }];

    const stored = [];
    for (const [name, group] of groupBy(envelopes, (envelope) => this.config.backendNameFor(envelope.channel))) {
      const adapter = this.config.backendAdapter(name);
      if (adapter instanceof Redis) {
        stored.push({ config: adapter.config, barriers: await this.persistRedis(group, adapter.config) });
      } else {
        const queuedMs = realtimeMilliseconds();
        for (const envelope of group) envelope.queued_ms = queuedMs;
        await adapter.enqueueMany(group);
      }
    }
    return stored;
  }

  async persistRedis(envelopes, config = this.config) {
    if (envelopes.length === 0) return [];
    const planned = envelopes.filter((e) => e.run_at !== undefined && e.run_at !== null);
    const ready = envelopes.filter((e) => e.run_at === undefined || e.run_at === null);
    const pool = await config.connect();
    const expected = [];
    let barriers = [];
    const replies = await pool.pipelined((pipeline) => {
      for (const envelope of planned) {
        const score = envelope.run_at;
        delete envelope.run_at;
        pipeline.call('ZADD', keyspace.PLANNED, score, encode(envelope));
        expected.push(anInteger);
      }
      barriers = this.persistReady(pipeline, ready, expected);
    });
    confirmReplies(replies, expected);
    return barriers;
  }

  // The envelope of a stored due job, normalized like a new publication but without publish interceptors: they ran when
  // the job was first published.
  promotionEnvelope(envelope) {
    const normalized = this.normalize(envelope);
    delete normalized.run_at;
    this.validateArguments(normalized.arguments);
    return normalized;
  }

  // Publishes a stored job through the current routing, without publish interceptors. Used to release a held due job
  // (HeldTask#requeue).
  async republish(envelope, source) {
    const normalized = remember(this.promotionEnvelope(envelope), source);
    const stored = await this.persist([normalized]);
    await this.emitPersisted([normalized], stored);
    return normalized.id;
  }

  // { envelope } for a member of PLANNED or RETRIES that can be promoted, or { reason } with a fixed reason code. Parser
  // messages are not returned because they can quote the job.
  promotionCandidate(raw) {
    const text = raw.toString();
    let original;
    try {
      original = JSON.parse(text);
    } catch {
      return { reason: 'invalid_json' };
    }
    if (!isPlainObject(original)) return { reason: 'not_an_object' };
    if (typeof original.task !== 'string' || !original.task) return { reason: 'invalid_task' };
    if (!Array.isArray(original.arguments)) return { reason: 'invalid_arguments' };
    if (Buffer.isBuffer(raw)) return { reason: 'unencodable' }; // it is not valid UTF-8
    let reason = 'unencodable';
    try {
      jobText(original);
      reason = 'invalid_envelope';
      return { envelope: remember(this.promotionEnvelope(original), { text, original }) };
    } catch (error) {
      // A TypeError comes from the job too: String refuses {"toString": 1}.
      if (!(error instanceof InvalidJobError || error instanceof TypeError)) throw error;
      return { reason };
    }
  }

  async emitPersisted(envelopes, stored) {
    for (const envelope of envelopes) {
      emit(this.config, 'enqueued', envelope);
      emit(this.config, 'journaled', envelope);
    }
    await this.releasePublications(stored);
  }

  normalize(envelope) {
    if (!isPlainObject(envelope)) throw new InvalidJobError('Task envelope must be an object');
    const item = { ...this.config.defaultTaskOptions, ...stringifyKeysShallow(envelope) };
    const { task, arguments: args } = item;
    if (!((typeof task === 'function') || (typeof task === 'string' && task))) {
      throw new InvalidJobError('Task envelope requires a non-empty task');
    }
    if (!Array.isArray(args)) throw new InvalidJobError('Task arguments must be an array');
    item.arguments = [...args];
    if (typeof task === 'function') item.task = require('./task').taskNameOf(task);
    item.channel = String(item.channel);
    item.id = item.id || crypto.randomUUID();
    item.created_ms ??= realtimeMilliseconds();
    return item;
  }

  async intercept(envelope) {
    const context = { task: envelope.task, envelope, redisPool: this.config.pool };
    return this.config.publishInterceptors.call(context, () => envelope);
  }

  // `expected` receives what each reply has to match.
  persistReady(pipeline, envelopes, expected) {
    const barriers = [];
    for (const [channel, group] of groupBy(envelopes, (envelope) => envelope.channel)) {
      pipeline.call('SADD', keyspace.CHANNELS, channel);
      expected.push(anInteger);
      const queuedMs = realtimeMilliseconds();
      const encoded = [];
      for (const envelope of group) {
        envelope.queued_ms = queuedMs;
        envelope[publicationBarrier.FIELD] = randomHex(16);
        encoded.push(encode(envelope));
        const barrier = publicationBarrier.prepare({ publication: envelope[publicationBarrier.FIELD] });
        publicationBarrier.mark(pipeline, barrier);
        expected.push(anOk);
        barriers.push(barrier);
      }
      pipeline.call('LPUSH', keyspace.channel(channel), ...encoded);
      expected.push((reply) => Number.isInteger(reply) && reply >= encoded.length);
    }
    return barriers;
  }

  // The jobs are published by then: an error would make the caller publish them again.
  async releasePublications(stored) {
    for (const { config, barriers } of stored) {
      if (barriers.length === 0) continue;
      try {
        await publicationBarrier.release(await config.connect(), barriers);
      } catch (error) {
        if (!(error instanceof RedisError)) throw error;
        this.config.logger.warn(`SolidJobs publication barrier release failed; waiting for expiry: ${error.name}: ${error.message}`);
      }
    }
  }

  validateArguments(args) {
    const invalid = invalidJsonValue(args);
    if (invalid === undefined) return;
    const message = `Task arguments must contain JSON-native values with plain object keys; found ${String(invalid)}`;
    const policy = this.config.onComplexArguments;
    if (policy === 'raise') throw new InvalidArgumentError(message);
    if (policy === 'warn') this.config.logger.warn(message);
  }
}

// Top-level keys only: argument payloads must stay untouched.
function stringifyKeysShallow(envelope) {
  return Object.fromEntries(Object.entries(envelope).map(([key, value]) => [String(key), value]));
}

module.exports = { Publisher, DEFAULT_CHUNK_SIZE, PLANNED_CHUNK_SIZE, invalidJsonValue };
