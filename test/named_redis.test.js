'use strict';

// A Redis of `backends` with its own `url`. The jobs go where the configuration says. A server only reads the Redis of
// `redisUrl`: it does not start with a channel whose jobs it would never run.
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const os = require('node:os');
const path = require('node:path');
const { spawnSync } = require('node:child_process');
const { setup, teardown, waitFor, recorder, REDIS_URL } = require('./helpers');
const { Record } = require('./support/jobs');
const { Conductor, ConfigurationError } = require('../lib');
const { RedisConnectionError } = require('../lib/errors');
const keyspace = require('../lib/keyspace');

const JOBS_FILE = path.join(__dirname, 'support', 'jobs.js');
const OTHER_DATABASE = REDIS_URL.replace(/\/\d+$/, '/14');
const SAME_DATABASE = REDIS_URL.replace('127.0.0.1', '127.1');
const CHOICES = ['a route', 'the default backend'];

let server;
test.afterEach(async () => {
  await server?.stop();
  server = null;
  await teardown();
});

// A named Redis is used by default, or for the channel only.
async function choose(choice, url) {
  const config = await setup({ concurrency: 1 });
  config.requires = [JOBS_FILE];
  config.pollIntervalAverage = 0.2;
  config.logger = recorder();
  config.backends = { main: { adapter: 'redis', url } };
  if (choice === 'a route') config.channelBackends = { default: 'main' };
  else config.backend = 'main';
  return config;
}

async function runsAJob(config) {
  const redis = await config.connect();
  await Record.enqueue('done');
  await server.start();
  await waitFor(async () => Number(await redis.call('SISMEMBER', 'test:done', 'done')) === 1);
}

const withUser = (url) => url.replace('://', '://reader:secret@');

for (const choice of CHOICES) {
  test(`a server refuses a channel that it would never run: ${choice}`, async () => {
    const config = await choose(choice, OTHER_DATABASE);
    server = new Conductor(config);
    let starts = 0;
    config.on('startup', () => { starts += 1; });

    await assert.rejects(server.start(), (error) => error instanceof ConfigurationError
      && error.message.includes(`default (backend main, ${OTHER_DATABASE})`) && error.message.includes(`reads ${REDIS_URL} `));

    assert.equal(starts, 0);
    assert.deepEqual(await (await config.connect()).call('KEYS', '*'), [], 'it must leave nothing behind');
    Object.assign(config, { backends: {}, backend: 'redis', channelBackends: {} });
    await runsAJob(config);
  });

  test(`a server runs the jobs of its Redis under another address: ${choice}`, async () => {
    const config = await choose(choice, SAME_DATABASE);
    server = new Conductor(config);
    await runsAJob(config);
    assert.deepEqual(config.logger.lines, []);
  });
}

test('a server starts when the two Redis cannot be compared', async () => {
  for (const [reason, url] of [[/NOPERM/, withUser(SAME_DATABASE)], [/RedisConnectionError/, 'redis://127.0.0.1:1/15']]) {
    const config = await choose('the default backend', url);
    await (await config.connect()).call('ACL', 'SETUSER', 'reader', 'on', '>secret', '+@all', '~solid_jobs:[^p]*');
    server = await new Conductor(config).start();
    const warning = config.logger.lines.find((line) => line.includes('could not compare the keyspace of Redis backend main'));
    assert.match(warning, reason);
    assert.match(warning, /does not run its jobs/);
    await server.stop();
  }
});

test('a channel of another server does not keep this one from starting', async () => {
  const config = await choose('a route', OTHER_DATABASE);
  config.channelBackends = { elsewhere: 'main' };
  server = new Conductor(config);
  await runsAJob(config);
  assert.deepEqual(config.logger.lines, []);
});

test('the refusal does not show a password', async () => {
  const config = await choose('the default backend', withUser(OTHER_DATABASE));
  await (await config.connect()).call('ACL', 'SETUSER', 'reader', 'on', '>secret', '+@all', '~*');
  await assert.rejects(new Conductor(config).start(), (error) => error.message.includes(OTHER_DATABASE) && !/reader|secret/.test(error.message));
  assert.deepEqual(config.logger.lines, []);
});

test('the command says why it does not start', () => {
  const directory = fs.mkdtempSync(path.join(os.tmpdir(), 'solid-jobs-named-'));
  const application = path.join(directory, 'app.js');
  fs.writeFileSync(application, `require(${JSON.stringify(path.join(__dirname, '..', 'lib'))}).configure({
    backends: { main: { adapter: 'redis', url: ${JSON.stringify(OTHER_DATABASE)} } }, backend: 'main' });`);
  try {
    const bin = path.join(__dirname, '..', 'bin', 'solid-jobs-node');
    const result = spawnSync(bin, ['-r', application, '-c', '1'], { env: { ...process.env, REDIS_URL }, timeout: 20_000 });
    assert.equal(result.status, 1, `it serves a channel that it cannot read: ${result.stderr}`);
    assert.match(result.stderr.toString(), /^solid-jobs-node: This server only reads .* default \(backend main, .*\)/m);
  } finally {
    fs.rmSync(directory, { recursive: true });
  }
});

test('a job of a named Redis does not start before its events are out', async () => {
  for (const choice of CHOICES) {
    const config = await choose(choice, OTHER_DATABASE);
    const other = await config.backendAdapter('main').config.connect();
    await other.call('FLUSHDB');
    const order = [];
    config.instrumenter = { instrument: (name) => order.push(name) };
    const release = other.idempotentCall.bind(other);
    other.idempotentCall = (...command) => {
      order.push('release');
      return release(...command);
    };
    await Record.enqueue(1);
    assert.deepEqual(order, ['job.enqueued', 'job.journaled', 'release'], choice);
    assert.equal(await other.call('LLEN', keyspace.channel('default')), 1);
    assert.deepEqual(await other.call('KEYS', 'solid_jobs:publication:*'), []);
    await other.call('FLUSHDB');
  }
});

// The job is stored by then: an error would make the caller publish it again.
test('a publication to a named Redis is a success whatever happens to the release of its barrier', async () => {
  const config = await choose('the default backend', OTHER_DATABASE);
  const adapter = config.backendAdapter('main');
  const other = await adapter.config.connect();
  await other.call('FLUSHDB');
  other.idempotentCall = async () => { throw new RedisConnectionError('release refused'); };
  const ids = [await Record.enqueue(1), (await adapter.enqueue({ task: 'Record', arguments: [2] })).id];
  const jobs = await other.call('LRANGE', keyspace.channel('default'), 0, -1);
  assert.deepEqual(jobs.map((raw) => JSON.parse(raw).id).reverse(), ids);
  assert.equal(config.logger.lines.length, 2);
  for (const line of config.logger.lines) assert.match(line, /barrier release failed.*release refused/);
  await other.call('FLUSHDB');
});
