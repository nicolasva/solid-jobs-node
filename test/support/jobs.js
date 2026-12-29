'use strict';

const fs = require('node:fs');
const { execSync } = require('node:child_process');
const { ExecutionHalt, Task, config } = require('../../lib');

const results = [];

class Record extends Task {
  async executeTask(value) {
    const redis = await require('../../lib').config().connect();
    await redis.call('SADD', 'test:done', String(value));
  }
}

class Flaky extends Task {
  static maxFailures = 3;

  static async retryDelay() {
    return 0.1;
  }

  async executeTask(key) {
    const redis = await require('../../lib').config().connect();
    const attempts = await redis.call('INCR', `test:flaky:${key}`);
    if (attempts < 3) throw new Error(`boom ${attempts}`);
    await redis.call('SADD', 'test:done', key);
  }
}

class Doomed extends Task {
  static maxFailures = 0;

  static async afterFinalFailure(envelope, error) {
    const redis = await require('../../lib').config().connect();
    await redis.call('SET', 'test:final_failure', `${envelope.id}:${error.message}`);
  }

  async executeTask() {
    throw new Error('doomed');
  }
}

// Kills the whole worker thread the first time it runs (crash before ack), succeeds when replayed.
class Crasher extends Task {
  async executeTask(value) {
    const redis = await require('../../lib').config().connect();
    const seen = await redis.call('INCR', `test:crash:${value}`);
    if (seen === 1) setTimeout(() => { throw new Error('thread crash'); }, 0);
    if (seen === 1) await new Promise((resolve) => setTimeout(resolve, 1000));
    await redis.call('SADD', 'test:done', String(value));
  }
}

class Slow extends Task {
  async executeTask(ms, value) {
    await new Promise((resolve) => setTimeout(resolve, ms));
    const redis = await require('../../lib').config().connect();
    await redis.call('SADD', 'test:done', String(value));
  }
}

class Sum extends Task {
  async executeTask(...numbers) {
    return numbers.reduce((a, b) => a + b, 0);
  }
}

// Counts its runs under a key, without the connection of the worker.
class Counted extends Task {
  static whileRunning = null;

  async executeTask(key, outcome) {
    const { Blueprint } = require('../../lib');
    const own = new Blueprint({ redisUrl: process.env.TEST_REDIS_URL || process.env.REDIS_URL, concurrency: 1 });
    try {
      await (await own.connect()).call('INCR', `test:runs:${key}`);
    } finally {
      own.close();
    }
    await Counted.whileRunning?.(key);
    if (outcome === 'fail') throw new Error(`failure of ${key}`);
  }
}

// Writes a line to a file, so that it needs no Redis. what: 'fail', 'exit' (the first time), 'quit' (each time), 'leave' (as 'quit',
// once `${file}.leave` exists), 'halt' (as 'exit', but through a defect after `ms`: no error of a job ends the loop of its worker),
// 'spin' or 'wait' for `ms`, 'block' in native code for `ms`, 'publish'.
class Marked extends Task {
  static maxFailures = 1;

  static retryDelay() {
    return 0.05;
  }

  async executeTask(file, line, what = null, ms = 0) {
    const first = !fs.readFileSync(file, 'utf8').split('\n').includes(line);
    fs.appendFileSync(file, `${line}\n`);
    if (what === 'fail') throw new Error('boom');
    while (what === 'leave' && !fs.existsSync(`${file}.leave`)) await new Promise((resolve) => setTimeout(resolve, 10));
    if (what === 'quit' || what === 'leave' || (what === 'exit' && first)) process.exit(3);
    if (what === 'halt' && first) config().instrumenter = { instrument() { throw new ExecutionHalt('a defect'); } };
    if (what === 'spin') for (const end = Date.now() + ms; Date.now() < end;);
    if (what === 'wait' || what === 'halt') await new Promise((resolve) => setTimeout(resolve, ms));
    if (what === 'block') execSync(`sleep ${ms / 1000}`);
    if (what === 'publish') await Record.withOptions({ channel: 'redis-channel' }).enqueue(line);
  }
}

module.exports = { Record, Flaky, Doomed, Crasher, Slow, Sum, Counted, Marked, results };
