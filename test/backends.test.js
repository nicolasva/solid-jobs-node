'use strict';

// The choice of the storage, channel by channel.
const test = require('node:test');
const assert = require('node:assert/strict');
const { setup, teardown, observer, recorder, REDIS_URL } = require('./helpers');
const { FakeEngine } = require('./support/fake_engine');
const { Record } = require('./support/jobs');
const { Backends, Blueprint, Channel, ConfigurationError, NotSupported, SolidEngine, SolidEngineConnectionError } = require('../lib');
const { Timer } = require('../lib/timer');
const { crc32Table } = require('../lib/backends/solid_engine');
const keyspace = require('../lib/keyspace');

let engine;
test.afterEach(async () => {
  await teardown();
  engine?.close();
  engine = null;
});

const otherDatabase = () => REDIS_URL.replace(/\/\d+$/, '/14');

test('without a choice, every channel stays in Redis', () => {
  const config = new Blueprint({ channels: ['a', 'b,3'] });
  assert.equal(config.routed(), false);
  assert.deepEqual(config.redisChannelEntries, [['a', 1], ['b', 3]]);
  assert.deepEqual(config.engineChannelEntries, []);
  assert.equal(config.engineBackend, null);
  assert.ok(config.backendAdapterFor('a') instanceof Backends.Redis);
});

test('the backend is chosen for all channels, or channel by channel', () => {
  const config = new Blueprint({ channels: ['critical', 'default', 'bulk,2', 'toString'] });
  config.backends = {
    redis: { adapter: 'solid_redis', url: 'redis://localhost:6379' },
    engine: { adapter: 'solid_engine', url: 'tcp://127.0.0.1:7777', lease_ms: 5000, channelIds: { bulk_mail: 7 } },
  };
  config.channelBackends = { default: 'engine', bulk: 'engine' };
  assert.equal(config.routed(), true);
  assert.deepEqual(config.redisChannelEntries, [['critical', 1], ['toString', 1]]);
  assert.deepEqual(config.engineChannelEntries, [['default', 1], ['bulk', 2]]);
  const adapter = config.engineBackend;
  assert.ok(adapter instanceof SolidEngine);
  assert.deepEqual([adapter.leaseMs, adapter.channelId('bulk_mail')], [5000, 7]);
  assert.equal(config.backendAdapterFor('bulk'), adapter);
  assert.notEqual(config.buildBackend('engine'), adapter);

  const copy = Blueprint.fromSnapshot(structuredClone(config.snapshot()));
  assert.equal(copy.backendNameFor('bulk'), 'engine');
  assert.equal(copy.engineBackend.leaseMs, 5000);
  assert.deepEqual(copy.channels, ['critical', 'toString'], 'the Redis workers only read their own channels');

  config.backend = 'solid_engine';
  config.url = 'unix:///tmp/none.sock';
  assert.deepEqual(config.redisChannelEntries, []);
  config.close();
});

test('a wrong choice is reported at once', () => {
  const config = new Blueprint();
  config.backend = 'solid_engine';
  assert.throws(() => config.engineBackend, ConfigurationError);
  config.url = 'http://example.org';
  assert.throws(() => config.engineBackend, ConfigurationError);
  config.backend = 'postgres';
  assert.throws(() => config.backendAdapterFor('default'), /Unknown backend adapter postgres/);
});

test('jobs go to the storage of their channel', async () => {
  engine = await FakeEngine.open();
  const config = await setup();
  config.instrumenter = observer();
  config.backends = { engine: { adapter: 'solid_engine', url: engine.url } };
  config.channelBackends = { bulk: 'engine' };
  const id = await Record.withOptions({ channel: 'bulk', maxFailures: 4 }).enqueue(1);
  await Record.enqueue(2);
  await Record.withOptions({ channel: 'bulk', delay: 60 }).enqueue(3);
  await Record.withOptions({ channel: 'bulk', retryWithin: 60 }).enqueue(4);
  assert.equal(await new Channel('default', config).size(), 1);
  assert.equal(await new Channel('bulk', config).size(), 0);
  const [first, planned, unbounded] = engine.jobs;
  const envelope = JSON.parse(first.payload);
  assert.deepEqual([envelope.id, envelope.task, envelope.arguments, envelope.channel], [id, 'Record', [1], 'bulk']);
  assert.ok(envelope.queued_ms && envelope.created_ms);
  assert.equal(first.channel, crc32Table(Buffer.from('bulk')) % 65535 + 1);
  assert.deepEqual([first.maxAttempts, first.delayMs], [5, 0]);
  assert.ok(planned.delayMs > 59_000 && planned.delayMs <= 60_000);
  assert.equal(JSON.parse(planned.payload).run_at, undefined);
  assert.equal(unbounded.maxAttempts, 0);
  assert.equal(config.instrumenter.names().filter((name) => name === 'job.enqueued').length, 4);
});

test('with SolidEngine only, a publication needs neither Redis nor Ruby', async () => {
  engine = await FakeEngine.open();
  const config = await setup();
  config.close();
  Object.assign(config, { backend: 'solid_engine', url: engine.url, gatewaySocket: null, redisUrl: 'redis://127.0.0.1:1/0', rubyCommand: ['/nonexistent'] });
  await Record.enqueueMany([[1], [2], [3]]);
  assert.equal(engine.jobs.length, 3);
  assert.equal(config.pool, null);
});

test('a push whose reply is lost says that its outcome is unknown', async () => {
  engine = await FakeEngine.open();
  const config = await setup();
  Object.assign(config, { backend: 'solid_engine', url: engine.url });
  engine.answer('push', 'close', { after: true });
  await assert.rejects(Record.enqueue(1), (error) => error instanceof SolidEngineConnectionError && error.outcomeUnknown === true);
  assert.equal(engine.jobs.length, 1, 'it is not sent again');
  engine.close();
  await assert.rejects(Record.enqueue(1), (error) => error instanceof SolidEngineConnectionError && error.outcomeUnknown === false);
});

test('both adapters keep the same contract, and say what they cannot do', async () => {
  engine = await FakeEngine.open();
  const config = await setup();
  config.backends = { engine: { adapter: 'solid_engine', url: engine.url } };
  for (const name of ['redis', 'engine']) {
    const adapter = config.backendAdapter(name);
    assert.ok(adapter instanceof Backends.Base);
    const { id, duplicate } = await adapter.enqueue({ task: 'Record', arguments: [1], channel: 'default' });
    assert.equal(duplicate, false);
    const claim = await adapter.claim('default');
    assert.deepEqual([claim.id, claim.channel, claim.envelope.arguments, claim.attempt], [id, 'default', [1], 1], name);
    await adapter.ack(claim);
    assert.equal(await adapter.claim('default'), null);
    assert.ok(adapter.supports('scheduling'));
    assert.equal(await adapter.recover(), 0);
  }
  const redis = config.backendAdapter('redis');
  assert.equal(redis.supports('get_job'), false);
  assert.equal(redis.supports('deduplication'), false);
  await assert.rejects(redis.getJob('x'), NotSupported);
  await assert.rejects(redis.failJob({}), NotSupported);
  assert.equal(config.backendAdapter('engine').supports('lease_extension'), true);

  await redis.enqueue({ task: 'Record', arguments: [2] });
  await redis.retryJob(await redis.claim('default'), { delay: 30 });
  await redis.schedule({ task: 'Record', arguments: [3] }, Date.now() / 1000 + 30);
  const pool = await config.connect();
  assert.deepEqual([await pool.call('ZCARD', keyspace.RETRIES), await pool.call('ZCARD', keyspace.PLANNED)], [1, 1]);
});

test('a second Redis has its own jobs; the same one under another URL stays the primary one', async () => {
  const config = await setup();
  config.logger = recorder();
  const { port } = new URL(REDIS_URL);
  config.backends = {
    other: { adapter: 'redis', url: otherDatabase() },
    same: { adapter: 'redis', url: `redis://127.1:${port}/15` },
  };
  config.channelBackends = { elsewhere: 'other', here: 'same' };
  const other = await config.backendAdapter('other').config.connect();
  await other.call('FLUSHDB');
  await Record.withOptions({ channel: 'elsewhere' }).enqueue(1);
  await Record.withOptions({ channel: 'here' }).enqueue(2);
  assert.equal(await other.call('LLEN', keyspace.channel('elsewhere')), 1);
  const redis = await config.connect();
  assert.equal(await redis.call('LLEN', keyspace.channel('elsewhere')), 0);
  assert.equal(await redis.call('LLEN', keyspace.channel('here')), 1);

  for (const channel of ['elsewhere', 'here']) {
    await redis.call('ZADD', keyspace.PLANNED, 1, JSON.stringify({ id: channel, task: 'Record', arguments: [], channel }));
  }
  assert.equal(await new Timer(config).enqueueDue(), 1);
  assert.equal(await redis.call('LLEN', keyspace.channel('here')), 2);
  assert.equal(await redis.call('ZCARD', keyspace.PLANNED), 1, 'the job of the other Redis is held');
  assert.equal(await redis.call('KEYS', `${keyspace.PROBE_PREFIX}*`).then((keys) => keys.length), 0);
  await other.call('FLUSHDB');
});

test('the default backend can be a Redis with its own URL', async () => {
  const config = await setup();
  config.backends = { main: { adapter: 'redis', url: otherDatabase() } };
  config.backend = 'main';
  const other = await config.backendAdapter('main').config.connect();
  await other.call('FLUSHDB');
  await Record.enqueue(1);
  assert.equal(await other.call('LLEN', keyspace.channel('default')), 1);
  assert.equal(await new Channel('default', config).size(), 0);
  await other.call('FLUSHDB');
});
