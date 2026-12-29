'use strict';

const keyspace = require('./keyspace');
const publicationBarrier = require('./publication_barrier');
const quarantine = require('./quarantine');
const { RedisCommandError } = require('./errors');
const { emit, workerAttributes } = require('./instrumentation');
const { evaluate, parseObject, randomHex, readable, sha1, sleep } = require('./utilities');

const TIMEOUT_MS = 250;
const IDLE_MIN_MS = 5;

// How many jobs a claim looks at, and after how long a whole row of them that waits for its publication is taken for
// an abandoned batch.
const LOOK_AHEAD = 20;
const ABANDONED_AFTER_MS = 5000;

// How often a claim logs that it has met something else than a job, or that Redis refuses the quarantine.
const NOTICE_INTERVAL_MS = 60_000;

// On a server that also works for SolidEngine, a job that is alone in Redis is not alone in the process. It takes so many
// crashes more to abandon it.
const DOUBT = 7;

// Finds the oldest job of the channel whose publication is finished. A job that still has its barrier keeps its place: its
// publisher is at work, or it has gone and the barrier will expire. Only a row of LOOK_AHEAD such jobs could stop the
// channel until then: once abandoned, it goes behind the others. Recovery names the barrier of a job without a publication
// field after the bytes of the job.
//
// An entry that is not a job also keeps its place. Once it is the oldest one, it is returned without a job, and `setAside`
// moves it.
//
// The scripts take the job out of the channel last, because Lua has no rollback, and with LREM, which does not reply with
// the job once more: each copy of a large one costs time.
const FIND = `\
local function read(payload)
  local readable, job = pcall(cjson.decode, payload)
  if readable and type(job) == "table" then
    local kind = type(job["id"])
    if kind == "string" or kind == "number" then
      return job
    end
  end
end

local function find(prefix)
  local barrier
  local function published(payload, job)
    local publication = job["${publicationBarrier.FIELD}"]
    if type(publication) ~= "string" then
      publication = redis.sha1hex(payload)
    end
    barrier = prefix .. publication
    return redis.call("exists", barrier) == 0
  end

  local payload = redis.call("lindex", KEYS[1], -1)
  if not payload then
    return nil
  end
  local job = read(payload)
  if not job then
    return payload
  end
  if published(payload, job) then
    return payload, job
  end

  for index = 2, ${LOOK_AHEAD} do
    payload = redis.call("lindex", KEYS[1], -index)
    if not payload then
      return nil
    end
    job = read(payload)
    if job and published(payload, job) then
      return payload, job
    end
  end

  if redis.call("pttl", barrier) < ${publicationBarrier.TIMEOUT_MS - ABANDONED_AFTER_MS} then
    for _ = 1, ${LOOK_AHEAD} do
      redis.call("lpush", KEYS[1], redis.call("rpop", KEYS[1]))
    end
  end
  return nil
end
`;

// Replies nil without a job, {payload} for an entry that is not a job, and 0 if this worker already has a claim. It only
// asks for a job when it has none, so Redis has run an earlier call too late, after the worker had given up waiting for its
// reply. A second claim would hide the first one.
//
// A server that ends takes all its jobs with it, and one of them can be the cause (see RESTORE_ONE in recovery.js). A job that
// was there `maxCrashes` times, and never alone, therefore runs alone the next time: either it ends well, or nothing else has
// ended the server. Two such jobs never run together on a server, the second one goes behind the others of its channel. The
// gate keeps the other workers of the server from taking a job. It holds
// - the channel of this job while the jobs that already run have time to end. Then it runs, with those that still do;
// - its claim token while it runs alone.
// It runs alone for 60 seconds the first time, then for twice as long after each crash, up to 68 hours. The jobs that already run
// have 60 seconds as well. The reply is {payload, 0, crashes} when it has to wait, and has the number of its crashes in third
// place when it starts alone at once.
//
// KEYS: channel, claimed list, claims of the node, attempts.
// ARGV: claim token, node, worker, time, prefix of the barriers, limit of the crashes (or empty). Then, only where they are
// needed, because each argument costs time: the job that ACK_AND_RESERVE ends (three places), DOUBT, the claim of the job that
// this worker ends before this one, and another time alone (for the tests of the Ruby version).
const RESERVE = `${FIND}\
local gate = KEYS[3] .. ":gate"
local waited
if redis.call("exists", KEYS[2], gate) > 0 then
  if redis.call("exists", KEYS[2]) == 1 then
    return 0
  end
  if redis.call("get", gate) ~= KEYS[1]
    or (redis.call("hlen", KEYS[3]) > 0 and redis.call("pttl", gate) > 5000) then
    return nil
  end
  redis.call("del", gate)
  waited = true
end
local payload, job = find(ARGV[5])
if not job then
  return payload and {payload}
end

local attempt = redis.call("hincrby", KEYS[4], job["id"], 1)
local limit = tonumber(ARGV[6])
local crashes, suspect
if limit and attempt > 1 then
  local id, doubt = job["id"]
  if type(id) == "number" then
    id = string.format("%.17g", id)
  end
  local counted = redis.pcall("hvals", "solid_jobs:crashes:" .. id)
  for _, running in ipairs(counted) do
    doubt = doubt or running ~= "1"
  end
  if doubt and #counted >= limit then
    local alone = tonumber(ARGV[12]) or 60000
    crashes = #counted
    local running = redis.call("hvals", KEYS[3])
    for _, metadata in ipairs(running) do
      local readable, claim = pcall(cjson.decode, metadata)
      if readable and claim["suspect"] then
        redis.call("hincrby", KEYS[4], job["id"], -1)
        redis.call("lpush", KEYS[1], payload)
        redis.call("lrem", KEYS[1], -1, payload)
        return nil
      end
    end
    if #running > 0 and not waited then
      redis.call("hincrby", KEYS[4], job["id"], -1)
      redis.call("set", gate, KEYS[1], "PX", alone + 5000)
      return {payload, 0, crashes}
    end
    suspect = true
    if #running == 0 then
      redis.call("set", gate, ARGV[1], "PX", alone * 2 ^ math.min(crashes - limit, 12))
    end
  end
end
local metadata = {
  task_id = job["id"],
  claim_token = ARGV[1],
  node_id = ARGV[2],
  executor_id = ARGV[3],
  channel = job["channel"],
  claimed_at = tonumber(ARGV[4]),
  attempt = attempt,
  max_crashes = limit,
  doubt = tonumber(ARGV[10]),
  behind = ARGV[11] ~= "" and ARGV[11] or nil,
  suspect = suspect
}
redis.call("hset", KEYS[3], ARGV[3], cjson.encode(metadata))
redis.call("lpush", KEYS[2], payload)
redis.call("lrem", KEYS[1], -1, payload)
return {payload, attempt, not waited and crashes or nil}
`;

const POP_READY = `${FIND}\
local payload, job = find(ARGV[1])
if not job then
  return payload and {payload}
end
redis.call("lrem", KEYS[1], -1, payload)
return payload
`;

const REGISTER = `\
local attempt = redis.call("hincrby", KEYS[2], ARGV[1], 1)
local metadata = cjson.decode(ARGV[3])
metadata["attempt"] = attempt
redis.call("hset", KEYS[1], ARGV[2], cjson.encode(metadata))
return attempt
`;

// Whether this is the claim with this token. It looks at the text first, because decoding each claim costs time.
const OWNS = `\
local function owns(metadata, token)
  return string.find(metadata, '"claim_token":"' .. token .. '"', 1, true)
    or cjson.decode(metadata)["claim_token"] == token
end
`;

const ACK = `${OWNS}\
local metadata = redis.call("hget", KEYS[2], ARGV[2])
if not metadata or not owns(metadata, ARGV[3]) then
  return 0
end
local removed = redis.call("lrem", KEYS[1], 1, ARGV[1])
redis.call("hdel", KEYS[2], ARGV[2])
if string.find(metadata, '"suspect":true', 1, true) then
  redis.call("del", KEYS[2] .. ":gate")
end
if removed > 0 then
  redis.call("hdel", KEYS[3], ARGV[4])
end
return removed
`;

const REQUEUE = `${OWNS}\
local metadata = redis.call("hget", KEYS[2], ARGV[2])
if not metadata or not owns(metadata, ARGV[3]) then
  return 0
end
local removed = redis.call("lrem", KEYS[1], 1, ARGV[1])
if removed > 0 then
  redis.call("rpush", KEYS[3], ARGV[1])
end
redis.call("hdel", KEYS[2], ARGV[2])
if string.find(metadata, '"suspect":true', 1, true) then
  redis.call("del", KEYS[2] .. ":gate")
end
return removed
`;

// Marks the jobs that a server still runs when it is told to stop: if its process is killed before they end, they are not the
// cause. But the job of a worker that has ended by itself is.
// KEYS: claims of the node. ARGV: the workers that have ended by themselves.
const STOPPING = `\
local ended = {}
for _, executor in ipairs(ARGV) do
  ended[executor] = true
end
local claims = redis.call("hgetall", KEYS[1])
for index = 1, #claims, 2 do
  local readable, claim = pcall(cjson.decode, claims[index + 1])
  if readable and type(claim) == "table" and not ended[claims[index]] then
    claim["stopping"] = true
    redis.call("hset", KEYS[1], claims[index], cjson.encode(claim))
  end
end
`;

// ACK, then RESERVE with its own keys and arguments. In one script, both run or none does: as two commands, a Redis
// that has restarted could know only the second script, and the finished job would run again.
const ACK_AND_RESERVE = `${OWNS}\
local acknowledged = 0
local held = redis.call("hget", KEYS[3], ARGV[3])
if held and owns(held, ARGV[8]) then
  acknowledged = redis.call("lrem", KEYS[2], 1, ARGV[7])
  redis.call("hdel", KEYS[3], ARGV[3])
  if string.find(held, '"suspect":true', 1, true) then
    redis.call("del", KEYS[3] .. ":gate")
  end
  if acknowledged > 0 then
    redis.call("hdel", KEYS[4], ARGV[9])
  end
end
local function reserve()
${RESERVE}end
return {acknowledged, reserve()}
`;

const [RESERVE_SHA, POP_READY_SHA, REGISTER_SHA, ACK_SHA, REQUEUE_SHA, ACK_AND_RESERVE_SHA] = [
  RESERVE, POP_READY, REGISTER, ACK, REQUEUE, ACK_AND_RESERVE].map(sha1);

function shuffled(list) {
  const copy = [...list];
  for (let i = copy.length - 1; i > 0; i -= 1) {
    const j = Math.floor(Math.random() * (i + 1));
    [copy[i], copy[j]] = [copy[j], copy[i]];
  }
  return copy;
}

const unique = (list) => [...new Set(list)];

// `payload` has the exact bytes of the job: a string, or a Buffer when they are not valid UTF-8.
class ClaimRecord {
  constructor(fields) {
    Object.assign(this, fields);
  }

  get id() {
    return this.envelope.id;
  }

  // ACK and REQUEUE only act for the claim token that they carry, so they are safe to repeat. The RPUSH of an
  // unreliable claim is not.
  async complete() {
    if (!this.claimedKey) return true;
    const removed = await evaluate(this.redisPool, ACK, ACK_SHA, [this.claimedKey, this.claimsKey, keyspace.ATTEMPTS],
      [this.payload, this.executorField, this.claimToken, this.envelope.id], { idempotent: true });
    return Number(removed) === 1;
  }

  async requeue() {
    const destination = keyspace.channel(this.channel);
    if (!this.claimedKey) {
      await this.redisPool.call('RPUSH', destination, this.payload);
      return true;
    }
    const removed = await evaluate(this.redisPool, REQUEUE, REQUEUE_SHA, [this.claimedKey, this.claimsKey, destination],
      [this.payload, this.executorField, this.claimToken], { idempotent: true });
    return Number(removed) === 1;
  }

  // Another server has taken this job back while this one was cut off from Redis. It has counted a crash that did not happen.
  async withdrawCrash() {
    await this.redisPool.idempotentCall('HDEL', keyspace.crashes(this.envelope.id), this.claimToken);
  }
}

// A server is told to stop, see STOPPING.
async function stopping(config, identity, ended) {
  const pool = await config.connect();
  await pool.idempotentCall('EVAL', STOPPING, 1, keyspace.claims(identity), ...ended);
}

class Claim {
  constructor(config, { identity = null, processorId = null } = {}) {
    this.config = config;
    this.redisPool = config.redisPool;
    this.channelOrder = config.channelOrder;
    this.channels = config.redisChannelEntries.flatMap(([name, weight]) => Array(weight).fill(keyspace.channel(name)));
    this.channelNames = new Map(this.channels.map((key) => [key, key.slice(keyspace.CHANNEL_PREFIX.length)]));
    this.availableChannels = this.channels;
    this.claimedKey = config.reliableFetch && identity ? keyspace.claimed(identity, processorId) : null;
    this.claimsKey = this.claimedKey ? keyspace.claims(identity) : null;
    this.behind = null;
    this.identity = identity;
    this.processorId = processorId;
    this.executorField = String(processorId);
    this.pausedRefreshAt = 0;
    this.channelIndex = 0;
    this.checkClaimed = Boolean(this.claimedKey);
    this.currentToken = null;
    this.pending = null;
    this.nextNotices = new Map();
  }

  // Holds the acknowledgement so the next reservation sends it in the same Redis round trip. The ack still goes
  // out before anything else the worker does, so fencing is unchanged; only the extra round trip disappears.
  async deferAck(record, onResult) {
    if (!record.claimedKey) {
      onResult(true);
      return;
    }
    await this.flush();
    this.pending = [record, onResult];
  }

  // The acknowledgement stays pending until Redis has confirmed it. Its job does not run again meanwhile, and no
  // other one is reserved.
  async flush() {
    if (!this.pending) return;
    const [record, onResult] = this.pending;
    let acknowledged;
    try {
      acknowledged = await record.complete();
    } catch (error) {
      this.connectionFailed();
      throw error;
    }
    this.pending = null;
    onResult(acknowledged);
  }

  // `behind`: the claim token of the job that this worker runs meanwhile. The next one only starts after it.
  async next(behind = null) {
    this.behind = behind;
    if (this.checkClaimed) {
      await this.flush();
      this.checkClaimed = false;
      const claim = await this.existingClaim();
      if (claim) return claim;
    }

    await this.refreshPaused();
    const channels = this.availableChannels;
    if (channels.length === 0) {
      await this.flush();
      await sleep(50);
      return null;
    }
    return (await (this.claimedKey ? this.claimReliable(channels) : this.claimUnreliable(channels))) || null;
  }

  connectionFailed() {
    this.checkClaimed = Boolean(this.claimedKey);
  }

  // The claim of a job that has left its channel, or the result of `setAside` if it is not a job: Redis can read some that
  // Node refuses.
  async record(payload, channel = null, claimToken = null, attempt = null) {
    const { envelope, reason } = quarantine.read(payload);
    const name = channel ?? envelope?.channel;
    if (reason || typeof name !== 'string') {
      const source = typeof name === 'string' ? keyspace.channel(name) : null;
      return this.setAside(payload, reason || 'missing_channel', { claimed: true, source });
    }
    publicationBarrier.strip(envelope);
    if (claimToken === null) [claimToken, attempt] = await this.register(envelope, name);
    this.currentToken = claimToken;
    const record = new ClaimRecord({
      channel: name, payload, envelope, redisPool: this.redisPool, claimedKey: this.claimedKey,
      claimsKey: this.claimsKey, executorField: this.executorField, claimToken, attempt, claims: this,
    });
    emit(this.config, 'reserved', envelope, { reservation_id: claimToken, attempt, ...workerAttributes(this.processorId) });
    return record;
  }

  // The job that this worker has in Redis without knowing it: the reply was lost, the call ran late, or the worker has been
  // started again. Null if the caller already has it: a program that uses the backend directly can ask again too early.
  async existingClaim() {
    const payload = await this.redisPool.execute(['LINDEX', this.claimedKey, -1], { exact: true });
    if (payload === null) return null;
    const { claim_token: token, task_id: id, attempt } = parseObject(await this.redisPool.call('HGET', this.claimsKey, this.executorField));
    if (token && token === this.currentToken) return null;
    const { envelope } = quarantine.read(payload);
    return token && envelope?.id === id ? this.record(payload, null, token, Number(attempt)) : this.record(payload);
  }

  // Moves what is not a job to the quarantine, from its channel (`source`) or from the claimed list. Without reliable fetch, a
  // claimed one is in no list. Resolves to false: the channel may have other jobs. Or to null if Redis refuses the
  // quarantine: the entry stays in its channel, and the others have their turn.
  async setAside(payload, reason, { claimed, source }) {
    const list = claimed ? this.claimedKey : source;
    const owner = claimed ? { claims: this.claimsKey, executor: this.executorField } : {};
    try {
      if (list) await quarantine.move(this.config, list, payload, reason, owner);
      else await quarantine.store(this.config, source, payload, reason);
    } catch (error) {
      if (!(error instanceof RedisCommandError) || !list || !source) throw error;
      await quarantine.postpone(this.config, list, source, payload, owner);
      this.notice('error', `SolidJobs could not move an entry of ${source} to the quarantine (${reason}), it stays there behind `
        + `the jobs: ${error.name}: ${error.message}`);
      return null;
    }
    this.notice('warn', `SolidJobs moved an entry of ${source || list} to the quarantine (${reason}); inspect it with QuarantinedTasks`);
    return false;
  }

  notice(level, message) {
    const now = performance.now();
    if (now < (this.nextNotices.get(level) || 0)) return;
    this.nextNotices.set(level, now + NOTICE_INTERVAL_MS);
    this.config.logger[level](message);
  }

  async register(envelope, channel) {
    if (!this.claimedKey) return [null, null];
    const claimToken = randomHex(16);
    const metadata = JSON.stringify({
      task_id: envelope.id, claim_token: claimToken, node_id: this.identity,
      executor_id: this.processorId, channel, claimed_at: Date.now() / 1000,
    });
    const attempt = await evaluate(this.redisPool, REGISTER, REGISTER_SHA,
      [this.claimsKey, keyspace.ATTEMPTS], [envelope.id, this.processorId, metadata]);
    return [claimToken, Number(attempt)];
  }

  nextChannel(channels) {
    if (this.channelOrder === 'shuffle') return channels[Math.floor(Math.random() * channels.length)];
    const channel = channels[this.channelIndex % channels.length];
    this.channelIndex += 1;
    return channel;
  }

  orderedSources(channels) {
    if (this.channelOrder === 'priority') return unique(channels);
    if (this.channelOrder === 'shuffle') return unique(shuffled(channels));
    return unique([this.nextChannel(channels), ...channels]);
  }

  async claimReliable(channels) {
    for (const source of this.orderedSources(channels)) {
      const claim = await this.claimNow(source);
      if (claim !== null) return this.busy(claim);
    }
    await this.idleSleep();
    return null;
  }

  async claimUnreliable(channels) {
    for (const source of this.orderedSources(channels)) {
      const reply = await evaluate(this.redisPool, POP_READY, POP_READY_SHA, [source], [keyspace.PUBLICATION_PREFIX],
        { exact: true });
      if (reply === null) continue;
      const claim = Array.isArray(reply)
        ? await this.setAside(reply[0], quarantine.refusalOf(reply[0]), { claimed: false, source })
        : await this.record(reply, this.channelNames.get(source));
      if (claim !== null) return this.busy(claim);
    }
    await this.idleSleep();
    return null;
  }

  busy(claim) {
    this.idleMs = IDLE_MIN_MS;
    return claim;
  }

  // Empty queues are polled quickly right after activity, backing off to TIMEOUT_MS when truly idle.
  async idleSleep() {
    const delay = this.idleMs || IDLE_MIN_MS;
    this.idleMs = Math.min(TIMEOUT_MS, delay * 2);
    await sleep(Math.min(TIMEOUT_MS, delay * (0.75 + Math.random() * 0.5)));
  }

  async claimNow(source) {
    const claimToken = randomHex(16);
    const keys = [source, this.claimedKey, this.claimsKey, keyspace.ATTEMPTS];
    const args = [claimToken, this.identity, this.processorId, Date.now() / 1000, keyspace.PUBLICATION_PREFIX, this.config.maxCrashes ?? ''];
    const options = this.config.mixed || this.behind ? [this.config.mixed ? DOUBT : '', this.behind ?? ''] : [];
    const result = this.pending
      ? await this.ackAndReserve(keys, args, options)
      : await evaluate(this.redisPool, RESERVE, RESERVE_SHA, keys, options.length ? [...args, '', '', '', ...options] : args, { exact: true });
    if (result === 0) return this.existingClaim();
    if (!result) return null;
    const [payload, attempt, crashes] = result;
    if (attempt === undefined) return this.setAside(payload, quarantine.refusalOf(payload), { claimed: false, source });
    if (crashes) this.reportSuspect(payload, crashes);
    if (attempt === 0) return null;
    return this.record(payload, this.channelNames.get(source), claimToken, Number(attempt));
  }

  reportSuspect(payload, crashes) {
    const { id, task } = parseObject(payload.toString());
    this.config.logger.warn(`SolidJobs lets job ${readable(id)} (${readable(task)}) run alone, this server takes no other one for a `
      + `while: it was running each of the ${crashes} times that its server has ended`);
  }

  async ackAndReserve(keys, args, options) {
    const [record, onResult] = this.pending;
    const [acknowledged, reservation] = await evaluate(this.redisPool, ACK_AND_RESERVE, ACK_AND_RESERVE_SHA, keys,
      [...args, record.payload, record.claimToken, record.envelope.id, ...options], { exact: true });
    this.pending = null;
    onResult(Number(acknowledged) === 1);
    return reservation;
  }

  async refreshPaused() {
    const now = performance.now();
    if (now < this.pausedRefreshAt) return;
    const paused = (await this.redisPool.call('SMEMBERS', keyspace.PAUSED_CHANNELS)) || [];
    this.availableChannels = paused.length === 0
      ? this.channels
      : this.channels.filter((key) => !paused.includes(this.channelNames.get(key)));
    this.pausedRefreshAt = now + 5000;
  }
}

module.exports = {
  Claim, ClaimRecord, stopping, RESERVE, POP_READY, REGISTER, ACK, REQUEUE, STOPPING, ACK_AND_RESERVE, TIMEOUT_MS,
};
