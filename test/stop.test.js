'use strict';

// The end of a server: one deadline for all, no job lost, and an exit status that tells the truth.
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const os = require('node:os');
const path = require('node:path');
const { spawn } = require('node:child_process');
const { setup, teardown, recorder, waitFor, REDIS_URL } = require('./helpers');
const { Marked, Record } = require('./support/jobs');
const { Channel, Conductor } = require('../lib');
const keyspace = require('../lib/keyspace');
const { sleep } = require('../lib/utilities');

const JOBS_FILE = path.join(__dirname, 'support', 'jobs.js');
let file;
let server;

test.beforeEach(() => {
  file = path.join(fs.mkdtempSync(path.join(os.tmpdir(), 'sj-stop-')), 'marks');
  fs.writeFileSync(file, '');
});

test.afterEach(async () => {
  await server?.stop();
  server = null;
  await teardown();
  fs.rmSync(path.dirname(file), { recursive: true, force: true });
});

const marks = () => fs.readFileSync(file, 'utf8').split('\n').filter(Boolean);

async function boot(options = {}) {
  const config = await setup({ concurrency: 2 });
  Object.assign(config, { requires: [JOBS_FILE], logger: recorder(), shutdownTimeout: 0.4, ...options });
  return config;
}

test('a job that outlives the stop is cut, and goes back to its channel at once', async () => {
  const config = await boot();
  await Marked.enqueue(file, 'endless', 'spin', 60_000);
  await Marked.enqueue(file, 'short', 'wait', 300);
  server = await new Conductor(config, { stopGrace: 0.4 }).start();
  await waitFor(() => marks().length === 2);
  const started = Date.now();
  const results = await server.stop();
  assert.ok(Date.now() - started < 2500, `${Date.now() - started} ms`);
  assert.deepEqual(results.map(({ status }) => status).sort(), ['stopped', 'terminated']);
  assert.deepEqual(server.abandoned, []);
  const [job, ...others] = await new Channel('default', config).tasks();
  assert.deepEqual([job.arguments[1], others.length], ['endless', 0]);
  const redis = await config.connect();
  assert.deepEqual(await redis.call('KEYS', `${keyspace.PREFIX}:node:*`), []);
});

test('a worker that cannot be ended is reported, and keeps its job until the node has gone', async () => {
  const config = await boot({ concurrency: 1 });
  await Marked.enqueue(file, 'blocked', 'block', 2500);
  server = await new Conductor(config, { stopGrace: 0.2 }).start();
  await waitFor(() => marks().length === 1);
  const results = await server.stop();
  assert.deepEqual(results, [{ status: 'abandoned' }]);
  assert.deepEqual(server.abandoned, ['worker 0']);
  assert.equal(await new Channel('default', config).size(), 0, 'another server would run it at the same time');
  await assert.rejects(server.start(), /cannot start again.*worker 0/);
  server = null;
});

function command(...args) {
  const env = { ...process.env, REDIS_URL, SOLID_JOBS_LOG_LEVEL: 'silent' };
  const child = spawn(process.execPath, [path.join(__dirname, 'support', 'quick_stop.js'), '-r', JOBS_FILE, '-c', '1', ...args], { env, stdio: 'ignore', detached: true });
  child.ended = new Promise((resolve) => child.once('exit', (code, signal) => resolve(code ?? signal)));
  return child;
}

test('the command ends with status 0 after a job that was cut, and does not wait for a blocked one', async () => {
  for (const [what, status] of [['spin', 0], ['block', 'SIGKILL']]) {
    const config = await boot();
    fs.writeFileSync(file, '');
    await Marked.enqueue(file, what, what, 8000);
    const child = command('-t', '0.2');
    await waitFor(() => marks().length === 1);
    const started = Date.now();
    child.kill('SIGTERM');
    assert.equal(await child.ended, status);
    assert.ok(Date.now() - started < 5000, `${what}: ${Date.now() - started} ms`);
    config.close();
  }
});

test('a signal that reaches all the processes of the server at once leaves no finished job without its confirmation', async () => {
  for (const signal of ['SIGTERM', 'SIGINT']) { // systemd and Heroku, Ctrl-C
    const config = await boot();
    fs.writeFileSync(file, '');
    await Marked.enqueue(file, 'last', 'wait', 500);
    const child = command('-t', '5');
    await waitFor(() => marks().length === 1);
    process.kill(-child.pid, signal);
    assert.equal(await child.ended, 0);
    const redis = await config.connect();
    assert.deepEqual(await redis.call('KEYS', `${keyspace.PREFIX}:node:*`), [], `${signal}: the job would run again`);
    assert.equal(await redis.call('GET', keyspace.PROCESSED), '1');
    config.close();
  }
});

test('a second signal does not cut the job in progress: foreman sends two of them for one Ctrl-C', async () => {
  const config = await boot();
  await Marked.enqueue(file, 'last', 'wait', 2000);
  const child = command('-t', '10');
  await waitFor(() => marks().length === 1);
  process.kill(-child.pid, 'SIGINT');
  await sleep(300);
  process.kill(-child.pid, 'SIGTERM');
  assert.equal(await child.ended, 0);
  const redis = await config.connect();
  assert.deepEqual(await redis.call('KEYS', `${keyspace.PREFIX}:node:*`), [], 'the job would run again');
  assert.equal(await redis.call('GET', keyspace.PROCESSED), '1');
});

test('the command obeys the signals that are sent to its node', async () => {
  await boot();
  const child = command();
  const { Nodes } = require('../lib');
  const node = await waitFor(async () => (await Nodes.list())[0]);
  await Record.enqueue('ran');
  const redis = await require('../lib').config().connect();
  await waitFor(async () => (await redis.call('SISMEMBER', 'test:done', 'ran')) === 1);
  await node.requestControl('shutdown');
  assert.equal(await child.ended, 0);
});
