'use strict';

// How a worker takes a job: from a channel that also holds something else than jobs, after a call that Redis has run too
// late, and while its channels are paused.
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const os = require('node:os');
const path = require('node:path');
const { setup, teardown, recorder, observer, waitFor, REDIS_URL } = require('./helpers');
const { Marked } = require('./support/jobs');
const { Backends, Blueprint, Channel, Conductor, QuarantinedTasks } = require('../lib');
const { Claim, RESERVE } = require('../lib/claim');
const { RedisCommandError } = require('../lib/errors');
const keyspace = require('../lib/keyspace');
const publicationBarrier = require('../lib/publication_barrier');

const CHANNEL = keyspace.channel('default');
const CLAIMED = keyspace.claimed('host:1:x', 0);
const CLAIMS = keyspace.claims('host:1:x');

const job = (id, more = {}) => JSON.stringify({ id, task: 'Record', arguments: [], channel: 'default', ...more });
const nested = (depth) => `{"id":"deep","task":"Record","arguments":${'['.repeat(depth)}1${']'.repeat(depth)}}`;

// What a channel can hold instead of a job, with the reason given in the quarantine. Redis and Node do not refuse the same
// JSON: Node does not read a line break within a text, and Redis neither half of a surrogate pair nor 1001 levels.
const UNREADABLE = [
  ['{broken', 'invalid_json'],
  ['', 'invalid_json'],
  [Buffer.from([0xff, 0xfe]), 'invalid_json'],
  ['{"id":"line","task":"Record","arguments":["a\nb"]}', 'invalid_json'],
  ['{"id":"nan","task":"Record","arguments":[NaN]}', 'invalid_json'],
  ['{"id":"half","task":"Record","arguments":["\\ud800"]}', 'invalid_json'],
  [nested(1000), 'invalid_json'],
  ['[]', 'not_an_object'],
  ['null', 'not_an_object'],
  ['"text"', 'not_an_object'],
  ['{"task":"Record","arguments":[]}', 'missing_id'],
  ['{"id":null,"task":"Record","arguments":[]}', 'missing_id'],
  ['{"id":["list"],"task":"Record","arguments":[]}', 'missing_id'],
  ['{"id":true,"task":"Record","arguments":[]}', 'missing_id'],
];

let config;
let redis;

async function boot(options = {}) {
  config = await setup({ concurrency: 1 });
  Object.assign(config, { logger: recorder(), instrumenter: observer(), ...options });
  redis = await config.connect();
}

test.beforeEach(() => boot());
test.afterEach(teardown);

const text = (raw) => Buffer.from(raw).toString('latin1');
const claimer = (blueprint = config) => new Claim(blueprint, { identity: 'host:1:x', processorId: 0 });
const waiting = async () => (await redis.execute(['LRANGE', CHANNEL, 0, -1], { exact: true })).map(text);
const leftovers = () => redis.call('KEYS', '*claim*');
const logged = (pattern) => config.logger.lines.filter((line) => pattern.test(line)).length;

// The first one is the oldest one.
const push = (...entries) => redis.call('LPUSH', CHANNEL, ...entries);

// The ids of the jobs that some calls give, each one completed at once.
async function take(claims, calls) {
  const ids = [];
  for (let call = 0; call < calls; call += 1) {
    const record = await claims.next();
    if (record) {
      ids.push(record.id);
      assert.equal(await record.complete(), true);
    }
  }
  return ids;
}

// Completes all jobs that can be taken, and returns their ids.
async function takeAll(claims = claimer()) {
  const ids = [];
  for (;;) {
    const before = await redis.call('LLEN', CHANNEL);
    const taken = await take(claims, 1);
    ids.push(...taken);
    if (taken.length === 0 && (await redis.call('LLEN', CHANNEL)) === before) return ids;
  }
}

async function assertQuarantined(expected) {
  const entries = await new QuarantinedTasks(config).tasks();
  assert.deepEqual(entries.map(({ raw, reason }) => [text(raw), reason]).sort(),
    expected.map(([raw, reason]) => [text(raw), reason]).sort());
}

for (const reliableFetch of [true, false]) {
  test(`an entry that is not a job goes to the quarantine (reliableFetch=${reliableFetch})`, async () => {
    await boot({ reliableFetch });
    for (const [index, [raw]] of UNREADABLE.entries()) await push(raw, job(`good-${index}`));
    assert.deepEqual(await takeAll(), UNREADABLE.map((_, index) => `good-${index}`));
    await assertQuarantined(UNREADABLE);
    assert.equal(config.instrumenter.events.filter(([name]) => name === 'job.quarantined').length, UNREADABLE.length);
    assert.deepEqual(await leftovers(), []);
  });

  // An ACL that lists the keys of an older version refuses the quarantine until somebody corrects it.
  test(`a refused quarantine stops neither the jobs of its channel nor the other channels (reliableFetch=${reliableFetch})`, async () => {
    // Without reliable fetch, an entry that only Node refuses has already left its channel.
    const entries = ['{broken', reliableFetch ? '{"id":"line","task":"Record","arguments":["a\nb"]}' : '[]'];
    await push(entries[0], job('first'), entries[1], job('second'));
    await redis.call('LPUSH', keyspace.channel('urgent'), '{broken');
    await redis.call('ACL', 'SETUSER', 'engine', 'reset', 'on', '>secret', '+@all', '~solid_jobs:[^q]*');
    const limited = new Blueprint({ redisUrl: REDIS_URL.replace('//', '//engine:secret@'), concurrency: 1, channels: ['urgent', 'default'] });
    Object.assign(limited, { logger: config.logger, reliableFetch, channelOrder: 'priority' });
    try {
      await limited.connect();
      const claims = claimer(limited);
      assert.deepEqual(await take(claims, 6), ['first', 'second']);
      assert.deepEqual((await waiting()).sort(), [...entries].sort(), 'the entries stay in their channel');
      assert.equal(await redis.call('LLEN', keyspace.channel('urgent')), 1);
      assert.deepEqual(await leftovers(), []);
      assert.equal(logged(/could not move an entry .* NOPERM/), 1, 'one error per minute is enough');

      await redis.call('ACL', 'SETUSER', 'engine', '~*');
      assert.deepEqual(await take(claims, 6), []);
      await assertQuarantined([...entries, '{broken'].map((raw) => [raw, raw === '[]' ? 'not_an_object' : 'invalid_json']));
      assert.deepEqual(await waiting(), []);
    } finally {
      limited.close();
      await redis.call('ACL', 'DELUSER', 'engine');
    }
  });
}

test('the quarantine of an entry is announced', async () => {
  await push('{"task":"Record","channel":"default","arguments":[]}', '{broken', '{broken', '{broken');
  await takeAll();
  const announced = config.instrumenter.events.filter(([name]) => name === 'job.quarantined').map(([, payload]) => payload);
  assert.deepEqual(announced.map(({ reason }) => reason).sort(), ['invalid_json', 'invalid_json', 'invalid_json', 'missing_id']);
  assert.deepEqual([...new Set(announced.map(({ source }) => source))], [CHANNEL]);
  assert.equal(logged(/to the quarantine/), 1, 'one warning per minute is enough');
});

test('a server goes on after entries that Node cannot read and jobs without an id', async () => {
  const file = path.join(fs.mkdtempSync(path.join(os.tmpdir(), 'sj-claim-')), 'marks');
  fs.writeFileSync(file, '');
  await push('{"task":"Marked","channel":"default","arguments":[]}', '{"id":"line","task":"Marked","arguments":["a\nb"]}', '{broken');
  await Marked.enqueue(file, 'good');
  config.requires = [path.join(__dirname, 'support', 'jobs.js')];
  const server = await new Conductor(config).start();
  try {
    await waitFor(() => fs.readFileSync(file, 'utf8') === 'good\n');
    assert.equal(server.stats().restarts, 0);
    assert.equal(await new QuarantinedTasks(config).size(), 3);
  } finally {
    await server.stop();
    fs.rmSync(path.dirname(file), { recursive: true });
  }
});

test('an entry that is not a job waits behind the jobs of a publication', async () => { // only the oldest one is moved
  await push(job('waiting', { [publicationBarrier.FIELD]: 'unfinished' }), '{broken', job('next'));
  await redis.call('SET', `${keyspace.PUBLICATION_PREFIX}unfinished`, 'owner', 'PX', publicationBarrier.TIMEOUT_MS);
  assert.deepEqual(await takeAll(), ['next']);
  assert.equal(await new QuarantinedTasks(config).size(), 0);
  await redis.call('DEL', `${keyspace.PUBLICATION_PREFIX}unfinished`);
  assert.deepEqual(await takeAll(), ['waiting']);
  await assertQuarantined([['{broken', 'invalid_json']]);
});

test('an acknowledgement that meets an entry that is not a job counts, and the next job is taken', async () => {
  await push(job('first'), '{broken', job('second'));
  const claims = claimer();
  const results = [];
  await claims.deferAck(await claims.next(), (acknowledged) => results.push(acknowledged));
  assert.equal(await claims.next(), null);
  assert.deepEqual(results, [true]);
  assert.equal((await claims.next()).id, 'second');
});

// The call of a worker that Redis has received long after it was sent.
const lateReservation = () => redis.call('EVAL', RESERVE, 4, CHANNEL, CLAIMED, CLAIMS, keyspace.ATTEMPTS,
  'late-token', 'host:1:x', 0, Date.now() / 1000, keyspace.PUBLICATION_PREFIX, 3);

test('a late reservation takes nothing while the worker has a job', async () => {
  await push(job('first'), job('second'));
  const claims = claimer();
  const first = await claims.next();
  assert.equal(await lateReservation(), 0);
  assert.equal(await first.complete(), true, 'the first reservation was replaced');
  assert.deepEqual(await takeAll(claims), ['second']);
  assert.deepEqual(await leftovers(), []);
});

for (const deferred of [false, true]) {
  test(`a late reservation is taken over by its worker (deferred acknowledgement: ${deferred})`, async () => {
    await push(job('first'), job('second'), job('third'));
    const claims = claimer();
    const first = await claims.next();
    if (deferred) await claims.deferAck(first, () => {});
    await first.complete();
    await lateReservation();
    const second = await claims.next();
    assert.deepEqual([second.id, second.claimToken, second.attempt], ['second', 'late-token', 1]);
    const reserved = config.instrumenter.events.filter(([name]) => name === 'job.reserved');
    assert.deepEqual(reserved.map(([, payload]) => [payload.job_id, payload.attempt]), [['first', 1], ['second', 1]]);
    assert.equal(await second.complete(), true);
    assert.deepEqual(await takeAll(claims), ['third']);
    assert.deepEqual(await leftovers(), []);
  });
}

test('the Redis backend gives no second job before the end of the first', async () => { // a program that asks too early
  await push(job('first'), job('second'));
  const backend = new Backends.Redis({ config });
  const first = await backend.claim('default');
  assert.equal(await backend.claim('default'), null);
  assert.equal(await backend.ack(first), true, 'the first reservation was replaced');
  assert.equal((await backend.claim('default')).id, 'second');
});

test('a job stays in its channel when Redis cannot store its reservation', async () => {
  for (const key of [CLAIMED, CLAIMS, keyspace.ATTEMPTS]) {
    await redis.call('FLUSHDB');
    await push(job('kept'));
    await redis.call('SET', key, 'neither a list nor a hash');
    await assert.rejects(claimer().next(), RedisCommandError, key);
    assert.deepEqual(await waiting(), [job('kept')], key);
    assert.equal(await redis.call('EXISTS', CLAIMED), key === CLAIMED ? 1 : 0, key);
  }
});

test('a worker whose channels are all paused takes nothing until one is resumed', async () => {
  await new Channel('default', config).pause();
  await push(job('waiting'));
  const claims = claimer();
  assert.equal(await claims.next(), null);
  await new Channel('default', config).resume();
  claims.pausedRefreshAt = 0; // instead of 5 seconds
  assert.deepEqual(await takeAll(claims), ['waiting']);
});
