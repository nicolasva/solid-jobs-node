'use strict';

const os = require('node:os');
const heartbeat = require('./heartbeat');
const keyspace = require('./keyspace');
const publicationBarrier = require('./publication_barrier');
const quarantine = require('./quarantine');
const { RedisCommandError, RedisError } = require('./errors');
const { emit } = require('./instrumentation');
const { scan } = require('./utilities');

const CLAIMED_PATTERN = `${keyspace.PREFIX}:node:*:claimed:*`;

// KEYS: claimed list, channel, publication barrier, claims of the node.
// ARGV: payload, barrier owner, barrier TTL (ms), executor.
// The payload is moved as it is: cjson would change its numbers and its empty lists. It leaves the claimed list last,
// because Lua has no rollback. Sent again after a lost reply, the call finds its own barrier.
const RESTORE_ONE = `\
if redis.call("lindex", KEYS[1], -1) == ARGV[1] then
  redis.call("set", KEYS[3], ARGV[2], "PX", ARGV[3])
  redis.call("rpush", KEYS[2], ARGV[1])
  redis.call("rpop", KEYS[1])
  if redis.call("exists", KEYS[1]) == 0 then
    redis.call("hdel", KEYS[4], ARGV[4])
  end
  return 1
end
if redis.call("get", KEYS[3]) == ARGV[2] then
  return 1
end
return 0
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
              if (await this.restoreOldest(list, keyspace.claims(identity), executor)) recovered += 1;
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

  async restoreOldest(list, claims, executor) {
    const payload = await this.pool.execute(['LINDEX', list, -1], { exact: true });
    if (payload === null) return false;
    const { envelope, reason = typeof envelope.channel === 'string' ? null : 'missing_channel' } = quarantine.read(payload);
    if (reason) {
      await quarantine.move(this.config, list, payload, reason, { claims, executor });
      this.report(['recovery', 'quarantined', list], 'warn',
        `SolidJobs moved an entry of ${list} to the quarantine (${reason}); inspect it with QuarantinedTasks`);
      return false;
    }
    const barrier = publicationBarrier.prepare({ publication: publicationBarrier.publicationOf(envelope, payload) });
    const moved = await this.pool.idempotentCall('EVAL', RESTORE_ONE, 4,
      list, keyspace.channel(envelope.channel), barrier.key, claims,
      payload, barrier.owner, publicationBarrier.TIMEOUT_MS, executor);
    if (Number(moved) !== 1) return false;
    emit(this.config, 'recovered', envelope);
    await this.releasePublication(barrier);
    return true;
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

module.exports = { call, patience, silence, RESTORE_ONE };
