'use strict';

const settings = require('../lib/settings');
const { Blueprint } = require('../lib/blueprint');
const { Engine } = require('../lib/engine');
const { sleep } = require('../lib/utilities');

const REDIS_URL = process.env.REDIS_URL || 'redis://127.0.0.1:6390/15';

// Fresh configuration + flushed database for each test.
async function setup(options = {}) {
  settings.reset();
  const config = settings.useConfig(new Blueprint({ redisUrl: REDIS_URL, ...options }));
  config.logger = { level: 'silent', debug() {}, info() {}, warn() {}, error() {} };
  const redis = await config.connect();
  await redis.call('FLUSHDB');
  return config;
}

async function teardown() {
  settings.reset();
}

async function waitFor(predicate, { timeout = 15000, interval = 50 } = {}) {
  const deadline = Date.now() + timeout;
  for (;;) {
    const value = await predicate();
    if (value) return value;
    if (Date.now() > deadline) throw new Error('waitFor timed out');
    await sleep(interval);
  }
}

// A logger that keeps its messages: `logger.lines` has 'warn ...' and 'error ...'.
function recorder() {
  const lines = [];
  const write = (level) => (message) => lines.push(`${level} ${message}`);
  return { level: 'silent', lines, debug() {}, info() {}, warn: write('warn'), error: write('error') };
}

// An instrumenter that keeps the events: `[name, payload]`.
function observer() {
  const events = [];
  return { events, instrument: (name, payload) => events.push([name, payload]), names: () => events.map(([name]) => name) };
}

// Runs an Engine in this thread, with its own connection, until `done(engine)` is true.
async function runEngine(config, done, { identity = 'host:1:engine', processorId = 0, timeout = 10000 } = {}) {
  const local = Blueprint.fromSnapshot(config.snapshot());
  Object.assign(local, { logger: config.logger, instrumenter: config.instrumenter });
  await local.connect();
  const engine = new Engine(local, { identity, processorId });
  const commands = [];
  const running = engine.run({ drain: () => commands.splice(0) });
  let failure = null;
  running.catch((error) => { failure = error; });
  try {
    await waitFor(async () => {
      if (failure) throw failure;
      return done(engine);
    }, { timeout, interval: 20 });
  } finally {
    commands.push('stop');
  }
  return running;
}

module.exports = { REDIS_URL, setup, teardown, waitFor, recorder, observer, runEngine };
