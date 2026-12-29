'use strict';

const os = require('node:os');
const heartbeat = require('./heartbeat');
const keyspace = require('./keyspace');
const publicationBarrier = require('./publication_barrier');
const quarantine = require('./quarantine');
const { RedisCommandError, RedisError } = require('./errors');
const { emit, workerAttributes } = require('./instrumentation');
const { parseObject, readable, scan } = require('./utilities');

const CLAIMED_PATTERN = `${keyspace.PREFIX}:node:*:claimed:*`;

// How long a crash counts after the last one.
const MEMORY_MS = 72 * 60 * 60 * 1000;

// What the discarded tasks and the events say of a job that is abandoned: the same in all languages.
const ABANDONED = 'SolidJobs::TooManyCrashes';

// Gives one job back to its channel, or abandons it.
//
// KEYS: claimed list, channel, publication barrier, claims of the node, attempts.
// ARGV: payload, barrier owner, barrier TTL (ms), executor, claim token, key of the crashes of the job, time that a crash counts
// (ms), how many jobs can have caused the end of this claim (empty: the script finds out), then for a job that is abandoned: key
// of the discarded tasks, time, oldest time and last rank that they keep, time in milliseconds, id of the job.
// The two keys among them are new here. Redis refuses a whole call for one of its KEYS, and the permissions of an older version
// do not name them.
//
// The jobs that can have ended a server are those that it was running. Not those that it had reserved ahead (`behind` names the
// claim that they wait for), nor those that a stop had to interrupt (`stopping`). The first call for a node writes their number
// into all its claims (`ended_with`), because each call takes one away. If one has no number, the node was judged by mistake
// and has taken this job since: they are counted again. A crash is a field of the job named after the claim, so it counts once,
// whatever is sent again or interrupted.
//
// The job is only abandoned if it was alone. So another job cannot be the cause, see RESERVE in claim.js.
//
// The payload is moved as it is: cjson would change its numbers and its empty lists. It leaves the claimed list last, because Lua
// has no rollback. Sent again after a lost reply, the call finds its own barrier.
//
// Replies 0 if there is nothing to do, {1, crashes, jobs} for a job given back and {2, crashes, 1} for an abandoned one. The number
// of jobs is 0 if this is no crash of the job, and -1 if Redis refuses the key of its crashes: it comes back all the same.
const RESTORE_ONE = `\
local function read(metadata)
  local readable, claim = pcall(cjson.decode, metadata or "")
  if readable and type(claim) == "table" and type(claim["claim_token"]) == "string" then
    return claim
  end
  return {claim_token = ""}
end

local function given_back(limit)
  local jobs = limit and redis.pcall("hget", ARGV[6], ARGV[5])
  if type(jobs) == "table" then
    return {1, 0, -1}
  end
  return {1, jobs and redis.call("hlen", ARGV[6]) or 0, tonumber(jobs or 0)}
end

-- The job with the reason of its end. Its other fields stay as they are
-- written. To find the commas between them, the rest is hidden in a copy.
local function abandoned_job(crashes)
  local function hide(text)
    return string.rep("_", #text)
  end
  local fields = string.match(ARGV[1], "{(.*)}")
  local commas = string.gsub(fields, string.char(92) .. ".", "__")
  commas = string.gsub(commas, '"[^"]*"', hide)
  commas = string.gsub(commas, "%b[]", hide)
  commas = string.gsub(commas, "%b{}", hide)

  local replaced = {
    ["${publicationBarrier.FIELD}"] = true,
    exception_type = true,
    exception_message = true,
    last_failed_ms = true,
    crash_count = true
  }
  local job, names, from = {}, {}, 1
  for comma in string.gmatch(commas .. ",", "(),") do
    local field = string.sub(fields, from, comma - 1)
    local name = string.match(field, '"([^"]*)"') or ""
    names[name] = true
    if not replaced[name] then
      table.insert(job, field)
    end
    from = comma + 1
  end
  if not names["first_failed_ms"] then
    table.insert(job, '"first_failed_ms":' .. ARGV[13])
  end
  if not names["failure_count"] then
    table.insert(job, '"failure_count":0')
  end
  table.insert(job, '"exception_type":"${ABANDONED}"')
  table.insert(job, '"exception_message":"its server has ended ' .. crashes .. ' times while it was running"')
  table.insert(job, '"last_failed_ms":' .. ARGV[13])
  table.insert(job, '"crash_count":' .. crashes)
  return "{" .. table.concat(job, ",") .. "}"
end

local claim = read(redis.call("hget", KEYS[4], ARGV[4]))
if redis.call("lindex", KEYS[1], -1) ~= ARGV[1] or claim["claim_token"] ~= ARGV[5] then
  local owner = redis.call("get", KEYS[3]) or ""
  if owner == ARGV[2] then
    return given_back(true)
  elseif string.sub(owner, 1, #ARGV[2] + 1) == ARGV[2] .. ":" then
    return {2, tonumber(string.sub(owner, #ARGV[2] + 2)), 1}
  end
  return 0
end

local limit = claim["max_crashes"]
local jobs = tonumber(ARGV[8])
if limit and not jobs then
  local entries, counted = redis.call("hgetall", KEYS[4]), true
  for index = 2, #entries, 2 do
    counted = counted and (string.find(entries[index], '"ended_with":', 1, true)
      or read(entries[index])["claim_token"] == "")
  end
  if not counted then
    local claims, tokens, running = {}, {}, 0
    for index = 1, #entries, 2 do
      local other = read(entries[index + 1])
      if other["claim_token"] ~= "" then
        claims[entries[index]] = other
        tokens[other["claim_token"]] = true
      end
    end
    for _, other in pairs(claims) do
      if other["stopping"] or (other["behind"] and tokens[other["behind"]]) then
        other["ended_with"] = 0
      else
        other["ended_with"] = nil
        running = running + 1
      end
    end
    for executor, other in pairs(claims) do
      other["ended_with"] = other["ended_with"] or running
      redis.call("hset", KEYS[4], executor, cjson.encode(other))
    end
    claim = claims[ARGV[4]]
  end
  jobs = claim["ended_with"]
end

local crashes, job
if limit and jobs > 0 then
  local counted = redis.pcall("hlen", ARGV[6])
  if type(counted) == "number" then
    crashes = counted + 1 - redis.call("hexists", ARGV[6], ARGV[5])
    if jobs == 1 and crashes > limit + (claim["doubt"] or 0) then
      job = abandoned_job(crashes)
    else
      redis.pcall("hset", ARGV[6], ARGV[5], jobs)
      redis.pcall("pexpire", ARGV[6], ARGV[7])
    end
  end
end

if job then
  redis.call("zadd", ARGV[9], ARGV[10], job)
  redis.call("zremrangebyscore", ARGV[9], "-inf", ARGV[11])
  redis.call("zremrangebyrank", ARGV[9], 0, ARGV[12])
  redis.call("set", KEYS[3], ARGV[2] .. ":" .. crashes, "PX", ARGV[3])
  redis.call("hdel", KEYS[5], ARGV[14])
  redis.call("del", ARGV[6])
else
  redis.call("set", KEYS[3], ARGV[2], "PX", ARGV[3])
  redis.call("rpush", KEYS[2], ARGV[1])
end
redis.call("rpop", KEYS[1])
if redis.call("exists", KEYS[1]) == 0 then
  redis.call("hdel", KEYS[4], ARGV[4])
end
if claim["suspect"] then
  redis.call("del", KEYS[4] .. ":gate")
end
if job then
  return {2, crashes, 1}
end
return given_back(limit)
`;

// Three missed beats, in seconds.
const patience = () => 3 * heartbeat.INTERVAL_MS / 1000;

// The seconds since the last beat of a node, infinite without any. Redis measures them, because the clocks of two hosts can
// differ. Only a beat that was cut before its EXPIRE has no time limit.
async function silence(pool, identity) {
  const key = keyspace.node(identity);
  const left = Number(await pool.call('PTTL', key));
  if (left >= 0) return heartbeat.TTL - left / 1000;
  const beat = Number(await pool.call('HGET', key, 'beat'));
  return beat ? Date.now() / 1000 - beat : Infinity;
}

function processGone(identity) {
  const [hostname, pid] = identity.split(':');
  if (hostname !== os.hostname() || !/^\d+$/.test(pid)) return false;
  try {
    process.kill(Number(pid), 0);
  } catch (error) {
    return error.code === 'ESRCH';
  }
  return false;
}

// The claimed lists of each node, with their executor.
async function claimedLists(pool) {
  const nodes = new Map();
  for (const list of await scan(pool, CLAIMED_PATTERN)) {
    const [node] = list.split(':claimed:', 1);
    const identity = node.slice(`${keyspace.PREFIX}:node:`.length);
    if (!nodes.has(identity)) nodes.set(identity, []);
    nodes.get(identity).push([list, list.slice(`${node}:claimed:`.length)]);
  }
  return nodes;
}

class Recovery {
  constructor(config, pool, { hostOnly = false, silentSince = null, report = null }) {
    this.config = config;
    this.pool = pool;
    this.hostOnly = hostOnly;
    this.silentSince = silentSince;
    this.report = report || ((key, level, message) => config.logger[level](message));
  }

  async run(deadIdentities, except) {
    let recovered = 0;
    const nodes = await claimedLists(this.pool);
    for (const identity of this.silentSince?.keys() ?? []) if (!nodes.has(identity)) this.silentSince.delete(identity);
    for (const [identity, lists] of nodes) {
      if (identity === except) continue;
      await this.guarded(keyspace.node(identity), async () => {
        if (!deadIdentities.includes(identity) && !(await this.gone(identity))) return;
        for (const [list, executor] of lists) {
          await this.guarded(list, async () => {
            const waiting = Number(await this.pool.call('LLEN', list));
            // Only as many jobs as the list has now: a node that is judged dead by mistake goes on taking some.
            for (let index = 0; index < waiting; index += 1) {
              if (await this.restoreOldest(list, identity, executor)) recovered += 1;
            }
          });
        }
      });
    }
    return recovered;
  }

  // Its beat has expired. Or its process is no longer on this host, and it has missed three beats: two containers can have the
  // same host name, and each one only sees its own processes.
  async gone(identity) {
    const silent = await silence(this.pool, identity);
    const lasting = this.lasting(identity, silent >= heartbeat.TTL / 2);
    if (silent < heartbeat.TTL || this.hostOnly) return silent >= patience() && processGone(identity);
    return lasting;
  }

  // Whether the scheduler has found this node silent for three beats. All beats vanish at once when the clock of Redis jumps
  // or when Redis starts again on an old copy, and the servers that live need a moment to beat again.
  lasting(identity, silent) {
    if (!this.silentSince) return true;
    if (!silent) {
      this.silentSince.delete(identity);
      return false;
    }
    const now = performance.now();
    if (!this.silentSince.has(identity)) this.silentSince.set(identity, now);
    return now - this.silentSince.get(identity) >= patience() * 1000;
  }

  // A list that Redis refuses to move, or a node that it refuses to judge, does not stop the others.
  async guarded(key, work) {
    try {
      await work();
    } catch (error) {
      if (!(error instanceof RedisCommandError)) throw error;
      this.report(['recovery', 'refused', key], 'error',
        `SolidJobs could not give back the jobs of ${key}, they stay there: ${error.name}: ${error.message}`);
    }
  }

  // What a worker of this server has left. Its job in progress, with this claim token, is the only cause of its end.
  async giveBack(identity, processorId, token) {
    for (const executor of [`${processorId}`, `${processorId}b`]) {
      const list = keyspace.claimed(identity, executor);
      await this.guarded(list, () => this.restoreOldest(list, identity, executor, token));
    }
  }

  // `cause`: the claim token of the job that has ended its worker, null if it had none. Undefined if the server has ended.
  async restoreOldest(list, identity, executor, cause = undefined) {
    const claims = keyspace.claims(identity);
    const payload = await this.pool.execute(['LINDEX', list, -1], { exact: true });
    if (payload === null) return false;
    const { envelope, reason = typeof envelope.channel === 'string' ? null : 'missing_channel' } = quarantine.read(payload);
    if (reason) {
      await quarantine.move(this.config, list, payload, reason, { claims, executor });
      this.report(['recovery', 'quarantined', list], 'warn',
        `SolidJobs moved an entry of ${list} to the quarantine (${reason}); inspect it with QuarantinedTasks`);
      return false;
    }
    const { claim_token: held, attempt, max_crashes: maxCrashes } = parseObject(await this.pool.call('HGET', claims, executor));
    const token = typeof held === 'string' ? held : '';
    const barrier = publicationBarrier.prepare({ publication: publicationBarrier.publicationOf(envelope, payload) });
    const now = Date.now();
    const jobsAtTheEnd = cause === undefined ? '' : Number(token === cause);
    const reply = await this.pool.idempotentCall('EVAL', RESTORE_ONE, 5,
      list, keyspace.channel(envelope.channel), barrier.key, claims, keyspace.ATTEMPTS,
      payload, barrier.owner, publicationBarrier.TIMEOUT_MS, executor, token, keyspace.crashes(envelope.id), MEMORY_MS, jobsAtTheEnd,
      keyspace.DISCARDED, now / 1000, now / 1000 - this.config.discardedRetention, -(this.config.discardedLimit + 1), now, envelope.id);
    const [outcome, crashes, jobs] = [reply].flat().map(Number);
    if (outcome === 0) return false;
    const attributes = {
      node_id: identity, reservation_id: token, attempt, ...workerAttributes(/^\d/.test(executor) ? parseInt(executor, 10) : executor),
    };
    if (jobs < 0) {
      this.report(['recovery', 'uncounted'], 'warn', 'SolidJobs cannot count the crashes of its jobs, because Redis refuses the keys '
        + `${keyspace.CRASHES_PREFIX}*: a job that ends its server each time comes back without a limit`);
    } else if (jobs > 0) {
      emit(this.config, 'crashed', envelope, {
        ...attributes, crashes, max_crashes: maxCrashes, jobs_in_progress: jobs, abandoned: outcome === 2,
      });
    }
    if (outcome === 2) {
      this.abandoned(envelope, crashes, attributes);
      return false;
    }
    emit(this.config, 'recovered', envelope);
    await this.releasePublication(barrier);
    return true;
  }

  // The code of the application does not run here: it may be what ends the servers.
  abandoned(envelope, crashes, attributes) {
    const reason = `its server has ended ${crashes} times while it was running`;
    emit(this.config, 'dead', envelope, { ...attributes, error_class: ABANDONED, error_message: reason });
    this.config.logger.error(`SolidJobs has abandoned job ${readable(envelope.id)} (${readable(envelope.task)}): ${reason}; inspect it with `
      + 'DiscardedTasks');
  }

  async releasePublication(barrier) {
    try {
      await publicationBarrier.release(this.pool, [barrier]);
    } catch (error) {
      if (!(error instanceof RedisError)) throw error;
      this.config.logger.warn(`SolidJobs recovery barrier release failed; waiting for expiry: ${error.name}: ${error.message}`);
    }
  }
}

// Takes back the jobs claimed by the nodes that are gone, and resolves to their number.
// `deadIdentities`: nodes that the caller knows to be gone. `except`: one that it knows to be alive, whatever its last beat
// says. `hostOnly`: leaves the other hosts to the scheduler of a server, which first makes sure that beats arrive.
// `silentSince`: a Map in which the scheduler keeps, between two calls, since when it finds nodes silent.
// `report(key, level, message)`: receives the errors of the scheduler, which logs them now and then.
async function call(config, deadIdentities = [], { except = null, ...options } = {}) {
  return new Recovery(config, await config.connect(), options).run(deadIdentities, except);
}

// Takes back what a worker of this server has left when it ended by itself, before another one takes its place. `token`: the claim
// token of its job in progress, null if it had none.
async function giveBack(config, identity, processorId, token) {
  await new Recovery(config, await config.connect(), {}).giveBack(identity, processorId, token);
}

module.exports = { call, giveBack, patience, silence, RESTORE_ONE };
