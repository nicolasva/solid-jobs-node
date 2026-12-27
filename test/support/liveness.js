'use strict';

// Recovery only takes the jobs of a server that has missed three beats, and a scheduler only judges the others while its
// own beat arrives. With these helpers, a test does not have to wait for it.
const heartbeat = require('../../lib/heartbeat');
const keyspace = require('../../lib/keyspace');

// A beat of `identity` from `silence` seconds ago, by the clock of Redis. The clock of its host is late by `late` seconds.
async function writeBeat(redis, identity, { silence = 0, late = 0 } = {}) {
  const key = keyspace.node(identity);
  await redis.call('HSET', key, 'beat', Date.now() / 1000 - silence - late);
  await redis.call('PEXPIRE', key, Math.round((heartbeat.TTL - silence) * 1000));
}

// For a scheduler that runs without its heartbeat.
const writeLastingBeat = (redis, identity) => writeBeat(redis, identity, { silence: -3600 });

// The heartbeat and the scheduler read this interval each time.
async function withBeatInterval(seconds, work) {
  const interval = heartbeat.INTERVAL_MS;
  heartbeat.INTERVAL_MS = seconds * 1000;
  try {
    return await work();
  } finally {
    heartbeat.INTERVAL_MS = interval;
  }
}

module.exports = { writeBeat, writeLastingBeat, withBeatInterval };
