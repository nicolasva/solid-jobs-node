'use strict';

// Whole servers on a real SolidEngine (set SOLID_ENGINE_BIN).
const test = require('node:test');
const assert = require('node:assert/strict');
const path = require('node:path');
const fs = require('node:fs');
const { spawn } = require('node:child_process');
const { setup, teardown, recorder, waitFor, REDIS_URL } = require('./helpers');
const { SolidEngineServer, engineTest } = require('./support/solid_engine');
const { Marked, Record } = require('./support/jobs');
const { Conductor } = require('../lib');
const keyspace = require('../lib/keyspace');

const JOBS_FILE = path.join(__dirname, 'support', 'jobs.js');
const BIN = path.join(__dirname, '..', 'bin', 'solid-jobs-node');

let engine;
let server;

test.afterEach(async () => {
  await server?.stop();
  server = null;
  await teardown();
  await engine?.close();
  engine = null;
});

// A configuration for which Redis and Ruby do not exist.
async function engineOnly({ durable, ...options } = {}) {
  engine = await SolidEngineServer.start({ durable });
  const config = await setup({ concurrency: 2 });
  config.close();
  Object.assign(config, {
    backend: 'solid_engine', url: engine.url, gatewaySocket: null, redisUrl: 'redis://127.0.0.1:1/0', rubyCommand: ['/nonexistent'],
    requires: [JOBS_FILE], logger: recorder(), ...options,
  });
  return config;
}

const count = (line) => engine.marks.filter((mark) => mark === line).length;

test('a server with SolidEngine only runs without Redis and without Ruby', engineTest, async () => {
  const config = await engineOnly();
  await Marked.enqueueMany(Array.from({ length: 50 }, (_, index) => [engine.file, `job-${index}`]));
  await Marked.enqueueAfter(0.3, engine.file, 'later');
  const failing = await Marked.enqueue(engine.file, 'failing', 'fail');
  server = await new Conductor(config).start();
  await waitFor(async () => new Set(engine.marks).size === 52 && (await config.engineBackend.job(failing)).state === 'dead');
  assert.equal(count('failing'), 2);
  assert.equal(await server.nextControlSignal(), null);
  const results = await server.stop();
  assert.deepEqual(results.map(({ status }) => status), ['stopped', 'stopped']);
  assert.equal(results.reduce((sum, { processed }) => sum + processed, 0), 51);
  assert.equal(results.reduce((sum, { failed }) => sum + failed, 0), 2);
  assert.equal((await config.engineBackend.stats()).claimed, 0);
  assert.equal(config.pool, null);
  assert.deepEqual(config.logger.lines, []);
});

test('one server serves the channels of both storages', engineTest, async () => {
  engine = await SolidEngineServer.start();
  const config = await setup({ concurrency: 2, channels: ['critical', 'bulk'] });
  Object.assign(config, { requires: [JOBS_FILE], pollIntervalAverage: 0.2, logger: recorder() });
  config.backends = { engine: { adapter: 'solid_engine', url: engine.url } };
  config.channelBackends = { bulk: 'engine' };
  await Record.withOptions({ channel: 'critical' }).enqueue('redis');
  await Marked.withOptions({ channel: 'bulk' }).enqueue(engine.file, 'engine');
  server = await new Conductor(config).start();
  const redis = await config.connect();
  await waitFor(async () => (await redis.call('SISMEMBER', 'test:done', 'redis')) === 1 && count('engine') === 1);
  const node = JSON.parse(await redis.call('HGET', keyspace.node(config.identity), 'info'));
  assert.deepEqual(node.channels, ['critical']);
  assert.equal((await server.stop()).length, 4);
  assert.deepEqual(config.logger.lines, []);
});

test('a job of an engine worker can publish to a Redis channel', engineTest, async () => {
  const config = await engineOnly();
  const { SOLID_JOBS_RUBY = 'ruby' } = process.env;
  Object.assign(config, { redisUrl: REDIS_URL, rubyCommand: SOLID_JOBS_RUBY.split(' ') });
  config.channelBackends = { 'redis-channel': 'redis' };
  for (const line of ['p1', 'p2', 'p3', 'p4']) await Marked.enqueue(engine.file, line, 'publish');
  server = await new Conductor(config).start();
  await waitFor(async () => new Set(engine.marks).size === 4);
  await waitFor(async () => (await (await config.connect()).call('LLEN', keyspace.channel('redis-channel'))) === 4);
});

test('the lease of a job that blocks its thread is extended', engineTest, async () => {
  const config = await engineOnly();
  config.backends = { solid_engine: { url: engine.url, leaseMs: 2000 } };
  const id = await Marked.enqueue(engine.file, 'spin', 'spin', 5000);
  server = await new Conductor(config).start();
  await waitFor(async () => (await config.engineBackend.job(id)).state === 'completed');
  assert.equal(count('spin'), 1);
  await waitFor(() => server.stats().busy === 0);
});

test('the job of a worker that dies is delivered again, by a new worker', engineTest, async () => {
  const config = await engineOnly({ concurrency: 1 });
  config.backends = { solid_engine: { url: engine.url, leaseMs: 500 } };
  const id = await Marked.enqueue(engine.file, 'exit', 'exit');
  server = await new Conductor(config).start();
  await waitFor(async () => (await config.engineBackend.job(id)).state === 'completed');
  assert.equal(count('exit'), 2);
  assert.equal(server.stats().restarts, 1);
});

test('a job that outlives the stop is cut, and delivered again after its lease', engineTest, async () => {
  const config = await engineOnly({ shutdownTimeout: 0.3 });
  config.backends = { solid_engine: { url: engine.url, leaseMs: 1000 } };
  const long = await Marked.enqueue(engine.file, 'long', 'spin', 60_000);
  const short = await Marked.enqueue(engine.file, 'short', 'wait', 200);
  server = await new Conductor(config, { stopGrace: 0.3 }).start();
  await waitFor(async () => new Set(engine.marks).size === 2);
  const started = Date.now();
  const results = await server.stop();
  assert.ok(Date.now() - started < 2000);
  assert.deepEqual(results.map(({ status }) => status).sort(), ['stopped', 'terminated']);
  assert.deepEqual(server.abandoned, []);
  assert.equal((await config.engineBackend.job(short)).state, 'completed');
  await waitFor(async () => (await config.engineBackend.job(long)).state === 'ready');
});

test('jobs and workers survive the end of a durable engine', engineTest, async () => {
  const config = await engineOnly({ durable: true });
  server = await new Conductor(config).start();
  await Marked.enqueue(engine.file, 'before');
  await waitFor(async () => count('before') === 1);
  await engine.end('SIGKILL');
  await assert.rejects(Marked.enqueue(engine.file, 'refused'), /SolidEngine|connection/);
  await engine.boot();
  await Marked.enqueue(engine.file, 'after');
  await waitFor(async () => count('after') === 1);
  assert.equal(server.stats().restarts, 0);
});

for (const [name, options, file] of [
  ['options', (url) => ['--backend', 'solid_engine', '--engine-url', url], null],
  ['a configuration file', () => [], (url) => ({ channels: ['default'], backends: { engine: { adapter: 'solid_engine', url } }, channel_backends: { default: 'engine' } })],
]) {
  test(`the command chooses SolidEngine through ${name}`, engineTest, async () => {
    await engineOnly();
    await Marked.enqueue(engine.file, 'cli');
    const args = ['-r', JOBS_FILE, '-c', '1', ...options(engine.url)];
    if (file) {
      const config = path.join(engine.directory, 'jobs.json');
      fs.writeFileSync(config, JSON.stringify(file(engine.url)));
      args.push('-C', config);
    }
    const env = { ...process.env, REDIS_URL: 'redis://127.0.0.1:1/0', SOLID_JOBS_RUBY: '/nonexistent', SOLID_JOBS_LOG_LEVEL: 'warn' };
    const child = spawn(process.execPath, [BIN, ...args], { env, stdio: ['ignore', 'inherit', 'pipe'] });
    let errors = '';
    child.stderr.on('data', (chunk) => { errors += chunk; });
    const exited = new Promise((resolve) => child.once('exit', resolve));
    await waitFor(() => count('cli') === 1 || child.exitCode !== null);
    child.kill('SIGTERM');
    assert.equal(await exited, 0, errors);
    assert.equal(count('cli'), 1);
    assert.equal(errors, '');
  });
}
