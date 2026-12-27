'use strict';

const crypto = require('node:crypto');
const keyspace = require('./keyspace');
const publicationBarrier = require('./publication_barrier');
const quarantine = require('./quarantine');
const recovery = require('./recovery');
const { RedisCommandError, RedisConnectionError, RedisError } = require('./errors');
const { emit } = require('./instrumentation');
const { encode } = require('./json_text');
const { Publisher } = require('./publisher');
const { evaluate, randomHex, realtimeMilliseconds, sha1, sleep } = require('./utilities');

const COLLECTIONS = [keyspace.RETRIES, keyspace.PLANNED];
const BATCH_SIZE = 100;
const SKIP_LIMIT = 1000;
const NOTICE_INTERVAL_MS = 60_000;

// KEYS: source set, channel list, CHANNELS set, publication barrier.
// ARGV: member, payload, owner token, barrier TTL (ms), channel, due cutoff.
// Key types are checked before the first write because Lua has no rollback. The score check keeps a late call from
// moving an identical member that was scheduled again. A call that finds the member gone but its own barrier owner in
// place is a replay of a call that succeeded.
const PROMOTE = `\
local expected = {"zset", "list", "set", "string"}
for index, key in ipairs(KEYS) do
  local kind = redis.call("type", key)["ok"]
  if kind ~= "none" and kind ~= expected[index] then
    return redis.error_reply("WRONGTYPE SolidJobs promotion: " .. key .. " is a " .. kind)
  end
end
local score = redis.call("zscore", KEYS[1], ARGV[1])
if score and tonumber(score) <= tonumber(ARGV[6]) then
  redis.call("zrem", KEYS[1], ARGV[1])
  redis.call("set", KEYS[4], ARGV[3], "PX", ARGV[4])
  redis.call("sadd", KEYS[3], ARGV[5])
  redis.call("lpush", KEYS[2], ARGV[2])
  return 1
end
if redis.call("get", KEYS[4]) == ARGV[3] then
  return 1
end
return 0
`;

// KEYS: source set, quarantine raw hash, quarantine metadata hash.
// ARGV: member, quarantine ID, metadata JSON, due cutoff.
const QUARANTINE = `\
local expected = {"zset", "hash", "hash"}
for index, key in ipairs(KEYS) do
  local kind = redis.call("type", key)["ok"]
  if kind ~= "none" and kind ~= expected[index] then
    return redis.error_reply("WRONGTYPE SolidJobs quarantine: " .. key .. " is a " .. kind)
  end
end
local score = redis.call("zscore", KEYS[1], ARGV[1])
if score and tonumber(score) <= tonumber(ARGV[4]) then
  redis.call("hset", KEYS[2], ARGV[2], ARGV[1])
  redis.call("hset", KEYS[3], ARGV[2], ARGV[3])
  redis.call("zrem", KEYS[1], ARGV[1])
  return 1
end
if redis.call("hexists", KEYS[2], ARGV[2]) == 1 then
  return 1
end
return 0
`;

const [PROMOTE_SHA, QUARANTINE_SHA] = [PROMOTE, QUARANTINE].map(sha1);

const describe = (error) => `${error.name}: ${error.message}`;

// Moves due jobs from PLANNED and RETRIES to READY, and gives back the claims of dead nodes. A due member leaves its set
// only through one atomic script: PROMOTE moves it to READY, QUARANTINE moves a member that cannot be read as a job to
// the quarantine. Reading is not destructive, so a lost reply or a killed scheduler never loses a job.
class Timer {
  constructor(config) {
    this.config = config;
    this.publisher = new Publisher(config);
    // The calls whose outcome is unknown: their reply was lost, or they failed with an error reply, which can also
    // answer the replay of a call that already ran. The next tick settles them.
    this.unconfirmed = [];
    this.resume = new Map();
    this.notices = new Map();
    this.connectionWarned = false;
    this.heardSince = null;
    this.silentSince = new Map();
    this.stopped = () => false;
  }

  async enqueueDue(now = Date.now() / 1000) {
    this.pruneNotices();
    let count = await this.settleUnconfirmed();
    for (const collection of COLLECTIONS) count += await this.promoteDue(collection, now);
    return count;
  }

  async run(stop) {
    this.stopped = stop;
    try {
      while (!stop()) {
        this.connectionWarned = false;
        await this.guarded('recovery', () => this.recover());
        await this.guarded('promotion', () => this.enqueueDue());
        await this.interruptibleSleep(this.randomizedInterval(), stop);
      }
    } finally {
      this.config.close();
    }
  }

  // Other nodes are only judged by a server whose own beat has reached Redis for some time. After an outage, or when Redis
  // refuses all beats, every node looks dead, and those that live need a moment to beat again.
  async recover() {
    const pool = await this.config.connect();
    if ((await recovery.silence(pool, this.config.identity)) >= recovery.patience()) {
      this.heardSince = null;
      return;
    }
    const now = performance.now();
    this.heardSince ??= now;
    if ((now - this.heardSince) / 1000 < recovery.patience()) return;
    await recovery.call(this.config, [], {
      except: this.config.identity, silentSince: this.silentSince, report: (...message) => this.logLimited(...message),
    });
  }

  // Each phase fails alone: an error in Recovery does not delay promotion. A connection error is logged once per tick.
  async guarded(phase, work) {
    try {
      await work();
    } catch (error) {
      if (error instanceof RedisConnectionError) {
        this.heardSince = null;
        if (this.connectionWarned) return;
        this.connectionWarned = true;
        this.config.logger.warn(`Redis scheduler poll failed, retrying: ${describe(error)}`);
      } else {
        this.logLimited(['phase', phase, error?.name], 'error', `SolidJobs scheduler ${phase} failed: ${error?.name}: ${error?.message}`);
      }
    }
  }

  // Reads due members in score order without removing them. Promoted, quarantined or vanished members leave the set;
  // skipped members (held, or refused by Redis) stay, so the read offset moves past them. After SKIP_LIMIT skipped
  // members the next tick resumes where this one stopped.
  async promoteDue(collection, now) {
    let offset = this.resume.get(collection) || 0;
    this.resume.delete(collection);
    const pool = await this.config.connect();
    let skipped = 0;
    let promoted = 0;
    for (;;) {
      const page = await pool.execute(
        ['ZRANGE', collection, '-inf', now, 'BYSCORE', 'LIMIT', offset, BATCH_SIZE, 'WITHSCORES'], { exact: true });
      if (page.length === 0) return promoted;
      for (let index = 0; index < page.length; index += 2) {
        if (this.stopped()) return promoted;
        const result = await this.transfer(collection, page[index], page[index + 1], now);
        if (result === 'promoted') promoted += 1;
        else if (result === 'skipped') {
          offset += 1;
          skipped += 1;
          if (skipped >= SKIP_LIMIT) {
            this.resume.set(collection, offset);
            return promoted;
          }
        }
      }
    }
  }

  async transfer(collection, raw, score, now) {
    const { envelope, reason } = this.publisher.promotionCandidate(raw);
    if (reason) return this.quarantine(collection, raw, reason, now);
    const { channel } = envelope;
    if (!(await this.config.localRedisChannel(channel))) return this.hold(collection, envelope, score);

    envelope.queued_ms = realtimeMilliseconds();
    envelope[publicationBarrier.FIELD] = randomHex(16);
    const barrier = publicationBarrier.prepare({ publication: envelope[publicationBarrier.FIELD] });
    const pending = { kind: 'promotion', barrier, envelope, source: collection, raw };
    let result;
    try {
      result = await this.evaluate(PROMOTE_SHA, PROMOTE,
        [collection, keyspace.channel(channel), keyspace.CHANNELS, barrier.key],
        [raw, encode(envelope), barrier.owner, publicationBarrier.TIMEOUT_MS, channel, now]);
    } catch (error) {
      if (!(error instanceof RedisCommandError)) throw this.interrupted(pending, error, `promotion of job ${envelope.id}`);
      this.unconfirmed.push(pending);
      this.logLimited(['command_error', collection, channel], 'error',
        `SolidJobs could not confirm the promotion of job ${envelope.id} from ${collection} to channel ${channel}: `
        + `${describe(error)}; the next tick checks whether Redis applied it and promotes the job again if not`);
      return 'skipped';
    }
    if (Number(result) !== 1) return 'gone';
    await this.confirm(envelope, barrier);
    return 'promoted';
  }

  confirm(envelope, barrier) {
    return this.publisher.emitPersisted([envelope], [{ config: this.config, barriers: [barrier] }]);
  }

  // Settles the calls whose outcome was unknown at the previous tick. For a PROMOTE call, the barrier owner token proves
  // that it moved the job, and a member still in its set shows that it did not: this tick promotes the member again.
  // Otherwise the outcome stays unknown: the job is in READY at most once, possibly without its events, and it is never
  // published again from here. A QUARANTINE call ran if its entry exists.
  //
  // An error reply to a check (for example NOPERM) drops its record and leaves the outcome unknown: the refusal can
  // last, and a kept record would then stop the promotion of every other job. No job depends on its record, which a
  // killed scheduler loses too: a promoted job runs once its barrier expires, any other one is still in its set. A
  // connection or protocol error ends the tick and keeps the records not settled yet.
  async settleUnconfirmed() {
    let settled = 0;
    while (this.unconfirmed.length > 0) {
      const [pending] = this.unconfirmed;
      let outcome;
      try {
        outcome = await this.outcomeOf(pending);
      } catch (error) {
        if (!(error instanceof RedisCommandError)) throw error;
        this.unconfirmed.shift();
        this.reportRefusedCheck(pending, error);
        continue;
      }
      this.unconfirmed.shift();
      if (outcome === 'promoted') {
        await this.confirm(pending.envelope, pending.barrier);
        settled += 1;
      } else if (outcome === 'quarantined') this.announceQuarantine(pending);
      else if (outcome === 'unknown') {
        this.config.logger.warn(`SolidJobs promotion outcome unknown for job ${pending.envelope.id} from ${pending.source}: `
          + 'if it was promoted, it is in READY once without job.enqueued and job.journaled events; it is not published again');
      }
    }
    return settled;
  }

  async outcomeOf(pending) {
    const pool = await this.config.connect();
    if (pending.kind === 'quarantine') {
      // QUARANTINE checks key types before writing: a quarantine key of another type shows that the call did not run,
      // and is not read as a hash.
      const applied = (await pool.call('TYPE', keyspace.QUARANTINE_RAW)) === 'hash'
        && Number(await pool.call('HEXISTS', keyspace.QUARANTINE_RAW, pending.id)) === 1;
      return applied ? 'quarantined' : 'not_applied';
    }
    if ((await pool.call('GET', pending.barrier.key)) === pending.barrier.owner) return 'promoted';
    return (await pool.call('ZSCORE', pending.source, pending.raw)) === null ? 'unknown' : 'not_applied';
  }

  // Limited per set, because a lasting refusal concerns every record.
  reportRefusedCheck(pending, error) {
    const [subject, result] = pending.kind === 'quarantine'
      ? [`quarantine outcome unknown for entry ${pending.id}`, 'the entry exists without a job.quarantined event']
      : [`promotion outcome unknown for job ${pending.envelope.id}`,
        'the job is in READY once without job.enqueued and job.journaled events and can run once its publication barrier expires'];
    this.logLimited(['refused_check', pending.kind, pending.source], 'warn',
      `SolidJobs ${subject} from ${pending.source}: Redis refused the check (${describe(error)}). `
      + `If the call ran, ${result}; if not, a member still in its set is tried again`);
  }

  // Records a call interrupted by a connection or protocol error for the next tick. The error ends this tick.
  interrupted(pending, error, subject) {
    if (error instanceof RedisError) {
      this.unconfirmed.push(pending);
      this.config.logger.warn(`SolidJobs ${subject} was interrupted (${error.name}); its outcome is checked at the next tick`);
    }
    return error;
  }

  hold(collection, envelope, score) {
    const { channel, id } = envelope;
    const backend = this.config.backendNameFor(channel);
    if (this.notice(['held_job', collection, id])) {
      const dueAt = Number(score);
      emit(this.config, 'promotion_blocked', envelope, {
        backend, source: collection, due_at: Number.isFinite(dueAt) ? dueAt : null,
      });
    }
    this.logLimited(['held', collection], 'warn',
      `SolidJobs is holding due jobs in ${collection} whose channel routes away from this Redis keyspace (for example job `
      + `${id}, channel ${channel}, backend ${backend}); list and release them with HeldTasks`);
    return 'skipped';
  }

  async quarantine(collection, raw, reason, now) {
    const id = crypto.randomUUID();
    const metadata = quarantine.describe(collection, raw, reason);
    const pending = { kind: 'quarantine', id, metadata, reason, source: collection };
    let result;
    try {
      result = await this.evaluate(QUARANTINE_SHA, QUARANTINE,
        [collection, keyspace.QUARANTINE_RAW, keyspace.QUARANTINE_META], [raw, id, JSON.stringify(metadata), now]);
    } catch (error) {
      if (!(error instanceof RedisCommandError)) throw this.interrupted(pending, error, `quarantine of a malformed member of ${collection}`);
      this.unconfirmed.push(pending);
      this.logLimited(['quarantine_error', collection], 'error',
        `SolidJobs could not confirm the quarantine of a malformed member of ${collection}: ${describe(error)}; `
        + 'the next tick checks whether Redis applied it and retries if not');
      return 'skipped';
    }
    if (Number(result) !== 1) return 'gone';
    this.announceQuarantine(pending);
    return 'quarantined';
  }

  announceQuarantine({ id, metadata, reason, source }) {
    quarantine.announce(this.config, id, metadata);
    this.logLimited(['quarantined', source], 'warn',
      `SolidJobs moved a malformed member of ${source} to the quarantine (${reason}); inspect it with QuarantinedTasks`);
  }

  // PROMOTE and QUARANTINE recognise their own token, so they are safe to repeat.
  async evaluate(sha, script, keys, args) {
    return evaluate(await this.config.connect(), script, sha, keys, args, { idempotent: true });
  }

  logLimited(key, level, message) {
    if (this.notice(key)) this.config.logger[level](message);
  }

  notice(parts) {
    const key = parts.join('\u0000');
    const now = performance.now();
    const last = this.notices.get(key);
    if (last !== undefined && now - last < NOTICE_INTERVAL_MS) return false;
    this.notices.set(key, now);
    return true;
  }

  pruneNotices() {
    const now = performance.now();
    for (const [key, noticedAt] of this.notices) if (now - noticedAt >= NOTICE_INTERVAL_MS) this.notices.delete(key);
  }

  randomizedInterval() {
    return Number(this.config.pollIntervalAverage) * (0.5 + Math.random()) * 1000;
  }

  async interruptibleSleep(duration, stop) {
    const deadline = performance.now() + duration;
    while (!stop() && performance.now() < deadline) await sleep(50);
  }
}

module.exports = { Timer, PROMOTE, QUARANTINE };
