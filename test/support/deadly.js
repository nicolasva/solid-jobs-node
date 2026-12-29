'use strict';

// The application of the servers that crash_limit.test.js starts. It counts what happens in the Redis of REDIS_URL.
const { Task, config } = require('../../lib');

const RUNNING = 'test:deadly:running';
const pause = (ms) => new Promise((resolve) => setTimeout(resolve, ms));
const count = async (event) => (await config().connect()).call('INCR', `test:deadly:${event}`);

// Whether a Long job is in progress on this server. It has a second to start.
async function longJob() {
  const redis = await config().connect();
  for (let tries = 0; tries < 100; tries += 1) {
    if (await redis.call('GET', RUNNING) === String(process.pid)) return true;
    await pause(10);
  }
  return false;
}

// Ends its server.
class Deadly extends Task {
  async executeTask() {
    await count(await longJob() ? 'together' : 'alone');
    process.kill(process.pid, 'SIGKILL');
    await pause(60_000);
  }
}

class Long extends Task {
  async executeTask(ms) {
    const redis = await config().connect();
    await redis.call('SET', RUNNING, process.pid);
    await count('started');
    await pause(ms);
    await redis.call('DEL', RUNNING);
    await count('ended');
  }
}

module.exports = { Deadly, Long };
