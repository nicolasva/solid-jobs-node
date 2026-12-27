'use strict';

// Read/inspect API over the SolidJobs Redis keyspace (counters, channels, nodes, claims...). All methods are async.
const keyspace = require('./keyspace');
const settings = require('./settings');
const { InvalidJobError } = require('./errors');
const { Publisher } = require('./publisher');
const { pairs, parseObject, scan } = require('./utilities');

const pool = (config) => (config || settings.config()).connect();
const toDate = (seconds) => (seconds === null || seconds === undefined ? null : new Date(Number(seconds) * 1000));

class Counters {
  constructor(config) {
    this.config = config || settings.config();
  }

  async completed() {
    return Number((await (await pool(this.config)).call('GET', keyspace.PROCESSED)) || 0);
  }

  async failed() {
    return Number((await (await pool(this.config)).call('GET', keyspace.FAILED)) || 0);
  }

  async ready() {
    let total = 0;
    for (const channel of await Channel.catalog(this.config)) total += await channel.size();
    return total;
  }

  async planned() {
    return Number(await (await pool(this.config)).call('ZCARD', keyspace.PLANNED));
  }

  async retrying() {
    return Number(await (await pool(this.config)).call('ZCARD', keyspace.RETRIES));
  }

  async discarded() {
    return Number(await (await pool(this.config)).call('ZCARD', keyspace.DISCARDED));
  }

  // Due jobs that the scheduler holds because their channel routes away from this Redis (see HeldTasks).
  async held() {
    return new HeldTasks(this.config, { limit: null }).size();
  }

  async quarantined() {
    return new QuarantinedTasks(this.config).size();
  }

  async nodes() {
    return Number(await (await pool(this.config)).call('SCARD', keyspace.NODES));
  }

  async executions() {
    let total = 0;
    for (const node of await Nodes.list(this.config)) total += node.activeCount();
    return total;
  }

  async reset() {
    await (await pool(this.config)).call('DEL', keyspace.PROCESSED, keyspace.FAILED);
    return this;
  }
}

// The JSON of a stored job that is published again, see json_text.js.
function sourceOf(raw) {
  if (Buffer.isBuffer(raw)) throw new InvalidJobError('The job is not valid UTF-8: it cannot be published again without a change');
  return { text: raw, original: JSON.parse(raw) };
}

// `raw` has the exact bytes of the job: a string, or a Buffer when they are not valid UTF-8.
class StoredTask {
  constructor(raw, { score = null, config, owner = null } = {}) {
    this.raw = raw;
    this.envelope = JSON.parse(raw.toString());
    this.score = score === null ? null : Number(score);
    this.config = config || settings.config();
    this.owner = owner;
  }

  get id() { return this.envelope.id; }

  get channel() { return this.envelope.channel; }

  get task() { return this.envelope.task; }

  get arguments() { return this.envelope.arguments; }

  get createdAt() { return this.millis('created_ms'); }

  get queuedAt() { return this.millis('queued_ms'); }

  get dueAt() { return toDate(this.score); }

  async remove() {
    const redis = await pool(this.config);
    if (this.owner instanceof TimedTasks) return redis.idempotentCall('ZREM', this.owner.key, this.raw);
    // Not safe to repeat: a list can hold the same bytes twice.
    if (this.owner instanceof Channel) return redis.call('LREM', this.owner.storageKey, 1, this.raw);
    return false;
  }

  // Publishes the job, then removes it from where it is stored. A failure in between leaves the job twice, never zero
  // times. It stays if a publish interceptor suppresses its publication.
  async requeue() {
    const id = await new Publisher(this.config).publish(this.envelope, { source: sourceOf(this.raw) });
    if (id) await this.remove();
    return id;
  }

  millis(field) {
    const value = this.envelope[field];
    return value ? toDate(Number(value) / 1000) : null;
  }
}

class Channel {
  constructor(name, config) {
    this.name = String(name);
    this.config = config || settings.config();
  }

  static async catalog(config) {
    const cfg = config || settings.config();
    const names = (await (await pool(cfg)).call('SMEMBERS', keyspace.CHANNELS)) || [];
    return names.sort().map((name) => new Channel(name, cfg));
  }

  get storageKey() {
    return keyspace.channel(this.name);
  }

  async tasks() {
    const raws = (await (await pool(this.config)).execute(['LRANGE', this.storageKey, 0, -1], { exact: true })) || [];
    return raws.reverse().map((raw) => new StoredTask(raw, { config: this.config, owner: this }));
  }

  async size() {
    return Number(await (await pool(this.config)).call('LLEN', this.storageKey));
  }

  async waitingTime() {
    const raw = await (await pool(this.config)).call('LINDEX', this.storageKey, -1);
    if (!raw) return 0;
    const envelope = JSON.parse(raw);
    const stamp = envelope.queued_ms || envelope.created_ms;
    return stamp ? Math.max(Date.now() / 1000 - Number(stamp) / 1000, 0) : 0;
  }

  async purge() {
    await (await pool(this.config)).pipelined((pipeline) => {
      pipeline.call('DEL', this.storageKey);
      pipeline.call('SREM', keyspace.CHANNELS, this.name);
    });
    return this;
  }

  async paused() {
    return Number(await (await pool(this.config)).call('SISMEMBER', keyspace.PAUSED_CHANNELS, this.name)) === 1;
  }

  async pause() {
    await (await pool(this.config)).call('SADD', keyspace.PAUSED_CHANNELS, this.name);
    return this;
  }

  async resume() {
    await (await pool(this.config)).call('SREM', keyspace.PAUSED_CHANNELS, this.name);
    return this;
  }
}

class TimedTasks {
  constructor(key, config) {
    this.key = key;
    this.config = config || settings.config();
  }

  async tasks() {
    const values = await (await pool(this.config)).execute(['ZRANGE', this.key, 0, -1, 'WITHSCORES'], { exact: true });
    return pairs(values).map(([raw, score]) => new StoredTask(raw, { score, config: this.config, owner: this }));
  }

  async size() {
    return Number(await (await pool(this.config)).call('ZCARD', this.key));
  }

  async purge() {
    await (await pool(this.config)).call('DEL', this.key);
    return this;
  }

  async locate(...ids) {
    const wanted = new Set(ids.flat());
    return (await this.tasks()).filter((task) => wanted.has(task.id));
  }

  async requeueAll() {
    for (const task of await this.tasks()) await task.requeue();
  }
}

class PlannedTasks extends TimedTasks {
  constructor(config) { super(keyspace.PLANNED, config); }
}

class RetryingTasks extends TimedTasks {
  constructor(config) { super(keyspace.RETRIES, config); }
}

class DiscardedTasks extends TimedTasks {
  constructor(config) { super(keyspace.DISCARDED, config); }
}

// A due job held in PLANNED or RETRIES because its channel routes to a backend outside this Redis.
class HeldTask extends StoredTask {
  constructor(raw, { channel, backend, ...options }) {
    super(raw, options);
    this.route = { channel, backend };
  }

  get channel() { return this.route.channel; }

  get backend() { return this.route.backend; }

  get source() { return this.owner.key; }

  // Publishes the job through the current routing, without publish interceptors, then removes it from its set. If the
  // removal fails after the publication, the job exists twice, never zero times.
  async requeue() {
    const id = await new Publisher(this.config).republish(this.envelope, sourceOf(this.raw));
    await this.remove();
    return id;
  }
}

// The due jobs that the scheduler holds instead of migrating them to another backend. Computed on read from the current
// routing: `for await (const task of new HeldTasks(config))`, or `await new HeldTasks(config).tasks()`.
class HeldTasks {
  static PAGE_SIZE = 1000;

  constructor(config, { limit = 10_000 } = {}) {
    this.config = config || settings.config();
    this.limit = limit;
  }

  async* [Symbol.asyncIterator]() {
    if (!this.config.routed()) return;
    const redis = await pool(this.config);
    const publisher = new Publisher(this.config);
    const cutoff = Date.now() / 1000;
    let found = 0;
    for (const key of [keyspace.RETRIES, keyspace.PLANNED]) {
      const owner = new TimedTasks(key, this.config);
      for (let offset = 0; ; offset += HeldTasks.PAGE_SIZE) {
        const page = await redis.execute(
          ['ZRANGE', key, '-inf', cutoff, 'BYSCORE', 'LIMIT', offset, HeldTasks.PAGE_SIZE, 'WITHSCORES'], { exact: true });
        if (page.length === 0) break;
        for (const [raw, score] of pairs(page)) {
          const { envelope } = publisher.promotionCandidate(raw);
          if (!envelope || (await this.config.localRedisChannel(envelope.channel))) continue;
          const { channel } = envelope;
          yield new HeldTask(raw, { score, channel, backend: this.config.backendNameFor(channel), config: this.config, owner });
          found += 1;
          if (this.limit && found >= this.limit) return;
        }
      }
    }
  }

  async tasks() {
    const tasks = [];
    for await (const task of this) tasks.push(task);
    return tasks;
  }

  async size() {
    return (await this.tasks()).length;
  }
}

// What could not be read as a job, moved byte for byte out of the way: a member of PLANNED or RETRIES, or an entry of a
// channel or of a claimed list (`source`).
class QuarantinedTask {
  constructor(id, raw, metadata, config) {
    this.id = id;
    this.raw = raw;
    this.metadata = metadata;
    this.config = config || settings.config();
  }

  get source() { return this.metadata.source; }

  get reason() { return this.metadata.reason; }

  get jobId() { return this.metadata.job_id; }

  get channel() { return this.metadata.channel; }

  get task() { return this.metadata.task; }

  get quarantinedAt() { return this.metadata.quarantined_ms ? new Date(Number(this.metadata.quarantined_ms)) : null; }

  async delete() {
    return new QuarantinedTasks(this.config).delete(this.id);
  }

  // Publishes a corrected envelope like any new job (publish interceptors included). The entry is deleted only after the
  // publication returned a job ID, so a failed or suppressed publication keeps it.
  async requeue(envelope) {
    const published = await new Publisher(this.config).publish(envelope);
    if (published) await this.delete();
    return published;
  }
}

class QuarantinedTasks {
  constructor(config) {
    this.config = config || settings.config();
  }

  async tasks() {
    const redis = await pool(this.config);
    const found = new Map();
    let cursor = '0';
    do {
      let fields;
      [cursor, fields] = await redis.execute(['HSCAN', keyspace.QUARANTINE_RAW, cursor, 'COUNT', 100], { exact: true });
      const entries = pairs(fields).filter(([id]) => !found.has(id));
      if (entries.length === 0) continue;
      const details = await redis.call('HMGET', keyspace.QUARANTINE_META, ...entries.map(([id]) => id));
      entries.forEach(([id, raw], index) => found.set(id, new QuarantinedTask(id, raw, parseObject(details[index]), this.config)));
    } while (cursor !== '0');
    return [...found.values()];
  }

  async size() {
    return Number(await (await pool(this.config)).call('HLEN', keyspace.QUARANTINE_RAW));
  }

  async find(id) {
    const redis = await pool(this.config);
    const raw = await redis.execute(['HGET', keyspace.QUARANTINE_RAW, id], { exact: true });
    if (raw === null) return null;
    return new QuarantinedTask(id, raw, parseObject(await redis.call('HGET', keyspace.QUARANTINE_META, id)), this.config);
  }

  async delete(id) {
    const [removed] = await (await pool(this.config)).pipelined((pipeline) => {
      pipeline.idempotentCall('HDEL', keyspace.QUARANTINE_RAW, id);
      pipeline.idempotentCall('HDEL', keyspace.QUARANTINE_META, id);
    });
    return Number(removed) === 1;
  }
}

class Execution {
  constructor(nodeId, executorId, raw) {
    this.nodeId = nodeId;
    this.executorId = executorId;
    this.attributes = JSON.parse(raw);
  }

  get channel() { return this.attributes.channel; }

  get envelope() { return this.attributes.envelope; }

  get claimToken() { return this.attributes.claim_token; }

  get startedAt() { return toDate(this.attributes.started_at); }

  get attempt() { return Number(this.attributes.attempt || 1); }
}

const CONTROL_SIGNALS = { pause: 'TSTP', shutdown: 'TERM', backtraces: 'TTIN' };

class Node {
  constructor(identity, attributes, config) {
    this.identity = identity;
    this.config = config || settings.config();
    this.attributes = attributes;
    this.info = JSON.parse(attributes.info || '{}');
  }

  static async load(identity, config) {
    const flat = await (await pool(config)).call('HGETALL', keyspace.node(identity));
    return new Node(identity, Object.fromEntries(pairs(flat)), config);
  }

  get hostname() { return this.info.hostname; }

  get pid() { return Number(this.info.pid || 0); }

  get channels() { return this.info.channels || []; }

  activeCount() { return Number(this.attributes.busy || 0); }

  concurrency() { return Number(this.attributes.concurrency || 0); }

  quiet() { return this.attributes.quiet === 'true'; }

  lastSeenAt() { return 'beat' in this.attributes ? toDate(this.attributes.beat) : null; }

  async requestControl(action) {
    const signal = CONTROL_SIGNALS[action];
    if (!signal) throw new RangeError(`Unknown control action ${action}`);
    await (await pool(this.config)).call('LPUSH', keyspace.nodeSignals(this.identity), signal);
    return true;
  }

  async executions() {
    const fields = await (await pool(this.config)).call('HGETALL', keyspace.nodeWork(this.identity));
    return pairs(fields).map(([executor, raw]) => new Execution(this.identity, executor, raw));
  }
}

class Nodes {
  static async list(config) {
    const redis = await pool(config);
    const nodes = [];
    for (const identity of (await redis.call('SMEMBERS', keyspace.NODES)) || []) {
      const node = await Node.load(identity, config);
      if (node.lastSeenAt() !== null) nodes.push(node);
      else await redis.call('SREM', keyspace.NODES, identity);
    }
    return nodes;
  }
}

class ClaimInfo {
  constructor(raw) {
    this.attributes = JSON.parse(raw);
  }

  get taskId() { return this.attributes.task_id; }

  get claimToken() { return this.attributes.claim_token; }

  get nodeId() { return this.attributes.node_id; }

  get executorId() { return this.attributes.executor_id; }

  get channel() { return this.attributes.channel; }

  get attempt() { return Number(this.attributes.attempt); }

  get claimedAt() { return toDate(this.attributes.claimed_at); }
}

class Claims {
  static async list(config) {
    const redis = await pool(config);
    const result = [];
    for (const key of await scan(redis, `${keyspace.PREFIX}:node:*:claims`)) {
      for (const raw of (await redis.call('HVALS', key)) || []) result.push(new ClaimInfo(raw));
    }
    return result;
  }

  static async findTask(taskId, config) {
    return (await Claims.list(config)).find((claim) => claim.taskId === taskId) || null;
  }
}

class Executions {
  static async list(config) {
    const all = [];
    for (const node of await Nodes.list(config)) all.push(...(await node.executions()));
    return all;
  }
}

module.exports = {
  Counters, StoredTask, Channel, TimedTasks, PlannedTasks, RetryingTasks, DiscardedTasks,
  HeldTask, HeldTasks, QuarantinedTask, QuarantinedTasks,
  Execution, Node, Nodes, ClaimInfo, Claims, Executions,
};
