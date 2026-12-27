'use strict';

// Where the scheduler, the workers and Recovery put what is not a job, byte for byte. QuarantinedTasks lists it.
const crypto = require('node:crypto');
const keyspace = require('./keyspace');
const { emit } = require('./instrumentation');
const { isPlainObject, parseObject, realtimeMilliseconds } = require('./utilities');

// Moves the oldest entry of a list. KEYS: list, quarantine raw hash, quarantine metadata hash, and for a claimed list the
// claims of its node. ARGV: entry, quarantine ID, metadata JSON, executor.
// The entry leaves its list last, because Lua has no rollback. Sent again after a lost reply, the call finds its own ID.
const FROM_LIST = `\
local expected = {"list", "hash", "hash", "hash"}
for index, key in ipairs(KEYS) do
  local kind = redis.call("type", key)["ok"]
  if kind ~= "none" and kind ~= expected[index] then
    return redis.error_reply("WRONGTYPE SolidJobs quarantine: " .. key .. " is a " .. kind)
  end
end
if redis.call("lindex", KEYS[1], -1) == ARGV[1] then
  redis.call("hset", KEYS[2], ARGV[2], ARGV[1])
  redis.call("hset", KEYS[3], ARGV[2], ARGV[3])
  redis.call("rpop", KEYS[1])
  if KEYS[4] and redis.call("exists", KEYS[1]) == 0 then
    redis.call("hdel", KEYS[4], ARGV[4])
  end
  return 1
end
return redis.call("hexists", KEYS[2], ARGV[2])
`;

// Puts the oldest entry of a list behind the jobs of its channel. KEYS: list, channel, and for a claimed list the claims of
// its node. ARGV: entry, executor.
const POSTPONE = `\
if redis.call("lindex", KEYS[1], -1) == ARGV[1] then
  redis.call("lpush", KEYS[2], ARGV[1])
  redis.call("rpop", KEYS[1])
  if KEYS[3] and redis.call("exists", KEYS[1]) == 0 then
    redis.call("hdel", KEYS[3], ARGV[2])
  end
end
`;

// `{ envelope }` of a job, or `{ reason }` with a fixed reason code. Redis reads JSON that Node refuses, such as a line
// break within a text.
function read(raw) {
  let envelope;
  try {
    envelope = JSON.parse(raw.toString());
  } catch {
    return { reason: 'invalid_json' };
  }
  if (!isPlainObject(envelope)) return { reason: 'not_an_object' };
  if (!['string', 'number'].includes(typeof envelope.id)) return { reason: 'missing_id' };
  return { envelope };
}

// Why Redis does not take `raw` for a job. Node may well read it: the parser of Redis refuses half of a surrogate pair, for
// example.
const refusalOf = (raw) => read(raw).reason || 'invalid_json';

// Resolves to false if another process has moved the entry meanwhile. `owner`: `{ claims, executor }` of a claimed list.
async function move(config, list, raw, reason, owner = {}) {
  const id = crypto.randomUUID();
  const metadata = describe(list, raw, reason);
  const keys = [list, keyspace.QUARANTINE_RAW, keyspace.QUARANTINE_META, owner.claims].filter(Boolean);
  const pool = await config.connect();
  const moved = await pool.idempotentCall('EVAL', FROM_LIST, keys.length, ...keys,
    raw, id, JSON.stringify(metadata), owner.executor ?? '');
  if (Number(moved) !== 1) return false;
  announce(config, id, metadata);
  return true;
}

// For an entry that Redis refuses to put in the quarantine: this can last, and the jobs of the channel do not wait for it.
async function postpone(config, list, channel, raw, owner = {}) {
  const keys = [list, channel, owner.claims].filter(Boolean);
  const pool = await config.connect();
  await pool.idempotentCall('EVAL', POSTPONE, keys.length, ...keys, raw, owner.executor ?? '');
}

// For an entry that has already left its list.
async function store(config, source, raw, reason) {
  const id = crypto.randomUUID();
  const metadata = describe(source, raw, reason);
  const pool = await config.connect();
  await pool.pipelined((pipeline) => {
    pipeline.idempotentCall('HSET', keyspace.QUARANTINE_RAW, id, raw);
    pipeline.idempotentCall('HSET', keyspace.QUARANTINE_META, id, JSON.stringify(metadata));
  });
  announce(config, id, metadata);
}

function announce(config, id, { job_id: jobId, channel, task, reason, source }) {
  emit(config, 'quarantined', { id: jobId, channel, task }, { quarantine_id: id, reason, source });
}

// Only a fixed reason code and identifiers that are text are kept: the exact bytes are stored apart, and parser messages
// can quote them.
function describe(source, raw, reason) {
  const metadata = { source, reason, quarantined_ms: realtimeMilliseconds() };
  const { id, channel, task } = parseObject(raw.toString());
  for (const [field, value] of Object.entries({ job_id: id, channel, task })) {
    if (Number.isInteger(value) || (typeof value === 'string' && !value.includes('\ufffd'))) metadata[field] = value;
  }
  return metadata;
}

module.exports = { FROM_LIST, POSTPONE, announce, describe, move, postpone, read, refusalOf, store };
