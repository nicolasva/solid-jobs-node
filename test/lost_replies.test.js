'use strict';

// What a broken connection to Redis, or an error that Redis answers, does to a job: it is neither lost nor run twice,
// and no worker ends.
const test = require('node:test');
const assert = require('node:assert/strict');
const { setup, teardown, recorder, observer, runEngine, waitFor, REDIS_URL } = require('./helpers');
const { LossyRedis } = require('./support/lossy_redis');
const { Record, Counted } = require('./support/jobs');
const { Channel } = require('../lib/catalog');
const { Blueprint } = require('../lib/blueprint');
const { RESERVE } = require('../lib/claim');
const { RedisConnectionError } = require('../lib/errors');
const { register } = require('../lib/task');
const { Timer } = require('../lib/timer');
const { sleep } = require('../lib/utilities');
const keyspace = require('../lib/keyspace');

let relay;
let direct;

// `redis` reaches Redis without the relay.
async function lossy() {
  relay = await LossyRedis.open(REDIS_URL);
  direct = new Blueprint({ redisUrl: REDIS_URL, concurrency: 1 });
  const config = await setup({ redisUrl: relay.url, concurrency: 1 });
  config.logger = recorder();
  config.instrumenter = observer();
  [Record, Counted].forEach(register);
  const redis = await direct.connect();
  await redis.call('SCRIPT', 'FLUSH'); // the relay recognises a script by its text, which is sent the first time
  return { config, redis };
}

test.afterEach(async () => {
  Counted.whileRunning = null;
  await teardown();
  direct?.close();
  relay?.close();
});

const runs = async (redis, key) => Number(await redis.call('GET', `test:runs:${key}`));

test('a publication whose reply is lost says that its outcome is unknown, and stores the job once', async () => {
  const { redis } = await lossy();
  relay.loseReply('LPUSH');
  await assert.rejects(Record.enqueue(1), (error) => error instanceof RedisConnectionError && error.outcomeUnknown === true);
  assert.equal(await redis.call('LLEN', keyspace.channel('default')), 1);
});

test('a publication that never arrives is reported, and can be repeated', async () => {
  const { redis } = await lossy();
  relay.loseRequest('ZADD');
  await assert.rejects(Record.enqueueAfter(60, 1), (error) => error instanceof RedisConnectionError);
  await Record.enqueueAfter(60, 1);
  assert.equal(await redis.call('ZCARD', keyspace.PLANNED), 1);
});

test('a job whose reservation got no reply runs once', async () => {
  const { config, redis } = await lossy();
  await Counted.enqueue('a');
  const lost = relay.loseReply('claim_token = ARGV[1]');
  await runEngine(config, async () => (await redis.call('LLEN', keyspace.channel('default'))) === 0 && (await runs(redis, 'a')) === 1);
  assert.equal(lost.hits, 1);
  assert.equal(await runs(redis, 'a'), 1);
  assert.equal(await redis.call('EXISTS', keyspace.claimed('host:1:engine', 0)), 0);
});

test('a reservation that Redis runs late leaves no job behind', async () => { // the worker has asked again meanwhile
  const { config, redis } = await lossy();
  const keys = Array.from({ length: 10 }, (_, index) => `late-${index}`);
  for (const key of keys) await Counted.enqueue(key);
  const late = relay.delay('claim_token = ARGV[1]', 600);
  Counted.whileRunning = () => sleep(150);
  const total = async () => (await Promise.all(keys.map((key) => runs(redis, key)))).reduce((sum, count) => sum + count);
  await runEngine(config, async () => late.arrived && (await total()) >= 10
    && (await redis.call('EXISTS', keyspace.claimed('host:1:engine', 0))) === 0);
  assert.equal(await total(), 10);
  assert.equal(await redis.call('LLEN', keyspace.channel('default')), 0);
  assert.deepEqual(config.logger.lines.filter((line) => line.includes('stale')), []);
});

for (const lose of ['loseRequest', 'loseReply']) {
  test(`a finished job does not run again after an acknowledgement cut by the network (${lose})`, async () => {
    const { config, redis } = await lossy();
    await Counted.enqueue('a');
    await Counted.enqueue('b');
    let cut = null;
    Counted.whileRunning = () => { cut ||= relay[lose]('EVALSHA', 3); }; // the acknowledgement of `a` comes next
    await runEngine(config, async () => (await runs(redis, 'b')) >= 1);
    assert.deepEqual([await runs(redis, 'a'), await runs(redis, 'b')], [1, 1]);
    assert.equal(cut.hits, 3);
    assert.equal(await redis.call('EXISTS', keyspace.claimed('host:1:engine', 0)), 0);
  });
}

test('a finished job does not run again when Redis has forgotten a part of the scripts', async () => {
  const { config, redis } = await lossy();
  for (const key of ['before', 'a', 'b']) await Counted.enqueue(key);
  let restarted = false;
  Counted.whileRunning = async (key) => {
    if (key !== 'a' || restarted) return;
    restarted = true;
    await redis.call('SCRIPT', 'FLUSH');
    await redis.call('SCRIPT', 'LOAD', RESERVE); // by another worker, which had no job
  };
  await runEngine(config, async () => (await runs(redis, 'b')) >= 1);
  assert.deepEqual([await runs(redis, 'a'), await runs(redis, 'b')], [1, 1]);
  assert.equal(await redis.call('EXISTS', keyspace.claimed('host:1:engine', 0)), 0);
});

test('an acknowledgement that Redis refuses for a while is repeated, and its job does not run again', async () => {
  const { config, redis } = await lossy();
  await Counted.enqueue('a');
  await runEngine(config, async () => {
    if ((await runs(redis, 'a')) === 1 && relay.rules.length === 0) relay.refuse('EVAL', 'LOADING Redis is loading', 6);
    return relay.rules[0]?.hits === 6 && (await redis.call('EXISTS', keyspace.claimed('host:1:engine', 0))) === 0;
  });
  assert.equal(await runs(redis, 'a'), 1);
});

test('a retry whose reply is lost is stored once, and the job does not run again meanwhile', async () => {
  const { config, redis } = await lossy();
  config.defaultTaskOptions.max_failures = 3;
  await Counted.enqueue('x', 'fail');
  const lost = relay.loseReply('ZADD', 2);
  await runEngine(config, async () => (await redis.call('ZCARD', keyspace.RETRIES)) > 0
    && (await redis.call('EXISTS', keyspace.claimed('host:1:engine', 0))) === 0);
  assert.equal(lost.hits, 2);
  assert.equal(await runs(redis, 'x'), 1);
  assert.equal(await redis.call('ZCARD', keyspace.RETRIES), 1);
});

test('a discarded job whose reply is lost is stored once', async () => {
  const { config, redis } = await lossy();
  await Counted.withOptions({ maxFailures: 0 }).enqueue('x', 'fail');
  relay.loseReply('ZREMRANGEBYRANK', 2);
  await runEngine(config, async () => (await redis.call('ZCARD', keyspace.DISCARDED)) > 0
    && (await redis.call('EXISTS', keyspace.claimed('host:1:engine', 0))) === 0);
  assert.equal(await runs(redis, 'x'), 1);
  assert.equal(await redis.call('ZCARD', keyspace.DISCARDED), 1);
});

for (const answer of ['LOADING Redis is loading the dataset in memory', "READONLY You can't write against a read only replica.",
  'NOPERM this user has no permissions', 'OOM command not allowed']) {
  test(`${answer.split(' ')[0]}: the error ends no engine, and each job runs once`, async () => {
    const { config, redis } = await lossy();
    config.defaultTaskOptions.max_failures = 3;
    await Counted.enqueue('a');
    await Counted.enqueue('x', 'fail');
    relay.refuse('EVALSHA', answer, 3);
    relay.refuse('ZADD', answer, 2);
    await runEngine(config, async () => (await runs(redis, 'a')) === 1 && (await redis.call('ZCARD', keyspace.RETRIES)) === 1);
    assert.deepEqual([await runs(redis, 'a'), await runs(redis, 'x')], [1, 1]);
  });
}

test('a planned job survives a promotion whose request or reply is lost', async () => {
  const { config, redis } = await lossy();
  for (const [index, lose] of ['loseRequest', 'loseReply'].entries()) {
    await redis.call('FLUSHDB');
    config.instrumenter.events.length = 0;
    await redis.call('ZADD', keyspace.PLANNED, 1, JSON.stringify({ id: `p${index}`, task: 'Record', arguments: [1], channel: 'default' }));
    const rule = relay[lose]('p' + index, 2);
    const timer = new Timer(config);
    await assert.rejects(timer.enqueueDue(), RedisConnectionError);
    await timer.enqueueDue();
    const jobs = await new Channel('default', direct).tasks();
    assert.deepEqual(jobs.map((job) => job.id), [`p${index}`], lose);
    assert.equal(await redis.call('ZCARD', keyspace.PLANNED), 0);
    assert.deepEqual(config.instrumenter.names(), ['job.enqueued', 'job.journaled'], lose);
    assert.equal(await redis.call('KEYS', `${keyspace.PUBLICATION_PREFIX}*`).then((keys) => keys.length), 0);
    assert.equal(rule.hits, 2);
  }
});

test('a server lives through an outage of Redis', async () => {
  const { config, redis } = await lossy();
  const { Conductor } = require('../lib');
  config.requires = [require.resolve('./support/jobs')];
  config.pollIntervalAverage = 0.2;
  const server = await new Conductor(config).start();
  const { target } = relay;
  relay.target = new URL('redis://127.0.0.1:1/0'); // nobody listens there
  for (const socket of relay.sockets) socket.destroy();
  await new Promise((resolve) => setTimeout(resolve, 1500));
  assert.equal(await server.nextControlSignal(), null);
  relay.target = target;
  await redis.call('ZADD', keyspace.PLANNED, 1, JSON.stringify({ id: 'after', task: 'Counted', arguments: ['after'], channel: 'default' }));
  await waitFor(async () => (await runs(redis, 'after')) === 1);
  assert.equal(server.stats().restarts, 0);
  const results = await server.stop();
  assert.deepEqual(results.map(({ status }) => status), ['stopped']);
});
