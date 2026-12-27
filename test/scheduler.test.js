'use strict';

// The scheduler moves the due jobs of all three languages, and keeps what it cannot move.
const test = require('node:test');
const assert = require('node:assert/strict');
const { setup, teardown, recorder, observer } = require('./helpers');
const { writeLastingBeat, withBeatInterval } = require('./support/liveness');
const { Channel, Counters, IntegrityCheck, PlannedTasks, Publisher } = require('../lib');
const lib = require('../lib');
const { Claim } = require('../lib/claim');
const { Timer } = require('../lib/timer');
const keyspace = require('../lib/keyspace');

test.afterEach(teardown);

async function boot(options) {
  const config = await setup(options);
  config.logger = recorder();
  config.instrumenter = observer();
  return { config, redis: await config.connect() };
}

const envelope = (id, extra = {}) => JSON.stringify({ id, task: 'Record', arguments: [1], channel: 'default', ...extra });
const ready = async (redis, channel = 'default') => redis.call('LRANGE', keyspace.channel(channel), 0, -1);
const hex = (value) => (Buffer.isBuffer(value) ? value : Buffer.from(value)).toString('hex');

test('a promoted job keeps the numbers that another language has written', async () => {
  const { config, redis } = await boot();
  const raw = '{"id":"n","task":"Record","channel":"default","arguments":[12345678901234567890, 1.0, {"at":1.50, "big": 9007199254740993}]}';
  await redis.call('ZADD', keyspace.PLANNED, 1, raw);
  assert.equal(await new Timer(config).enqueueDue(), 1);
  const [stored] = await ready(redis);
  assert.match(stored, /"arguments":\[12345678901234567890, 1\.0, \{"at":1\.50, "big": 9007199254740993\}\]/);
  const [job] = await new Channel('default', config).tasks();
  assert.equal(job.envelope.max_failures, 25);
  await job.requeue();
  assert.match((await ready(redis))[0], /12345678901234567890, 1\.0, \{"at":1\.50, "big": 9007199254740993\}/);
});

test('publish interceptors do not run again for a job that becomes due', async () => {
  const { config, redis } = await boot();
  let calls = 0;
  config.publishInterceptors.use((context, proceed) => { calls += 1; return proceed(); });
  await new Publisher(config).publish({ task: 'Record', arguments: [1], run_at: Date.now() / 1000 - 1 });
  assert.equal(calls, 1);
  assert.equal(await new Timer(config).enqueueDue(), 1);
  assert.equal(calls, 1);
  assert.equal((await ready(redis)).length, 1);
});

test('a member that is not a job goes to the quarantine byte for byte, and the others are promoted', async () => {
  const { config, redis } = await boot();
  const malformed = {
    '{"id":"cut","task":"Rec': 'invalid_json',
    '[1,2]': 'not_an_object',
    '{"id":"t","arguments":[]}': 'invalid_task',
    '{"id":"a","task":"Record","arguments":{}}': 'invalid_arguments',
    '{"id":"h","task":"Record","arguments":["half of an emoji \\ud83d"]}': 'unencodable',
    [`{"id":"d","task":"Record","arguments":${'['.repeat(1000)}${']'.repeat(1000)}}`]: 'invalid_envelope',
  };
  const binary = Buffer.concat([Buffer.from('{"id":"b","task":"Record","arguments":["'), Buffer.from([0xff, 0xfe]), Buffer.from('"],"channel":"default"}')]);
  for (const raw of [...Object.keys(malformed), binary]) await redis.call('ZADD', keyspace.PLANNED, 1, raw);
  await redis.call('ZADD', keyspace.PLANNED, 2, envelope('good'));

  assert.equal(await new Timer(config).enqueueDue(), 1);
  assert.equal(await redis.call('ZCARD', keyspace.PLANNED), 0);
  const tasks = await new lib.QuarantinedTasks(config).tasks();
  assert.equal(tasks.length, 7);
  for (const task of tasks) {
    const text = task.raw.toString();
    assert.equal(task.reason, malformed[text] || 'unencodable');
    assert.equal(task.source, keyspace.PLANNED);
  }
  assert.equal(tasks.filter((task) => hex(task.raw) === hex(binary)).length, 1);
  assert.equal(await new Counters(config).quarantined(), 7);
  assert.equal(config.instrumenter.names().filter((name) => name === 'job.quarantined').length, 7);
  assert.equal(config.logger.lines.filter((line) => line.includes('quarantine')).length, 1, 'one message per minute');

  const report = await IntegrityCheck.call({ expectedJobIds: ['good', 't', 'a', 'b', 'h'], config });
  assert.deepEqual(report.lost, []);
  assert.equal(report.quarantined.length, 7);
  assert.equal(report.ok(), false);

  const entry = tasks.find((task) => task.jobId === 'a');
  await entry.requeue({ task: 'Record', arguments: [], id: 'a' });
  assert.equal(await new lib.QuarantinedTasks(config).find(entry.id), null);
  assert.equal((await ready(redis)).length, 2);
});

test('a job whose channel has left this Redis is held, reported and released by hand', async () => {
  const { config, redis } = await boot();
  await redis.call('ZADD', keyspace.RETRIES, 1, envelope('stays', { channel: 'moved' }));
  await redis.call('ZADD', keyspace.PLANNED, 1, envelope('goes'));
  config.channelBackends = { moved: 'solid_engine' };

  const timer = new Timer(config);
  assert.equal(await timer.enqueueDue(), 1);
  assert.equal(await timer.enqueueDue(), 0);
  assert.equal(await redis.call('ZCARD', keyspace.RETRIES), 1);
  assert.equal((await ready(redis)).length, 1);
  const blocked = config.instrumenter.events.filter(([name]) => name === 'job.promotion_blocked');
  assert.deepEqual(blocked.map(([, payload]) => [payload.job_id, payload.backend, payload.due_at]), [['stays', 'solid_engine', 1]]);

  const [held] = await new lib.HeldTasks(config).tasks();
  assert.deepEqual([held.id, held.channel, held.backend, held.source, held.dueAt.getTime()],
    ['stays', 'moved', 'solid_engine', keyspace.RETRIES, 1000]);
  assert.equal(await new Counters(config).held(), 1);

  config.channelBackends = {};
  assert.equal(await new Counters(config).held(), 0);
  assert.equal(await timer.enqueueDue(), 1);
  assert.equal((await ready(redis, 'moved')).length, 1);
});

test('more held jobs than one tick reads do not stop the others', async () => {
  const { config, redis } = await boot();
  config.channelBackends = { moved: 'solid_engine' };
  await redis.pipelined((pipeline) => {
    for (let index = 0; index < 1500; index += 1) pipeline.call('ZADD', keyspace.PLANNED, 1, envelope(`held-${index}`, { channel: 'moved' }));
    pipeline.call('ZADD', keyspace.PLANNED, 2, envelope('behind'));
  });
  const timer = new Timer(config);
  assert.equal(await timer.enqueueDue(), 0);
  assert.equal(await timer.enqueueDue(), 1);
  assert.equal(await redis.call('ZCARD', keyspace.PLANNED), 1500);
});

test('a Redis that refuses one channel does not stop the others, and the job stays', async () => {
  const { config, redis } = await boot();
  await redis.call('SET', keyspace.channel('broken'), 'not a list');
  await redis.call('ZADD', keyspace.PLANNED, 1, envelope('blocked', { channel: 'broken' }));
  await redis.call('ZADD', keyspace.PLANNED, 2, envelope('good'));
  const timer = new Timer(config);
  assert.equal(await timer.enqueueDue(), 1);
  assert.equal(await redis.call('ZCARD', keyspace.PLANNED), 1);
  await redis.call('DEL', keyspace.channel('broken'));
  assert.equal(await timer.enqueueDue(), 1);
  assert.equal((await ready(redis, 'broken')).length, 1);
});

test('an error in recovery does not stop the promotion', async () => {
  const { config, redis } = await boot();
  await redis.call('SET', keyspace.claimed('gone:1:x', 0), 'not a list');
  await redis.call('ZADD', keyspace.PLANNED, 1, envelope('due'));
  const local = Object.assign(lib.Blueprint.fromSnapshot(config.snapshot()), { logger: config.logger, pollIntervalAverage: 0.05 });
  await writeLastingBeat(redis, local.identity);
  let ticks = 0;
  await withBeatInterval(0, () => new Timer(local).run(() => { ticks += 1; return ticks > 60; }));
  assert.equal((await ready(redis)).length, 1);
  assert.equal(config.logger.lines.filter((line) => line.startsWith('error SolidJobs could not give back the jobs of')).length, 1);
});

test('a job whose publisher has gone does not stop the jobs behind it', async () => {
  const { config, redis } = await boot();
  await redis.call('SET', `${keyspace.PUBLICATION_PREFIX}p1`, 'owner', 'PX', 30_000);
  await redis.call('LPUSH', keyspace.channel('default'), envelope('unfinished', { _solid_jobs_publication: 'p1' }));
  await redis.call('LPUSH', keyspace.channel('default'), envelope('next'));
  const claim = new Claim(config, { identity: 'host:1:c', processorId: 0 });
  const record = await claim.next();
  assert.equal(record?.envelope.id, 'next');
  assert.equal(record.id, 'next');
  assert.equal((await ready(redis)).length, 1, 'it keeps its place');
  assert.equal(await record.complete(), true);
});

test('recovery gives a job back byte for byte', async () => {
  const { config, redis } = await boot();
  const raw = '{"id":"r","task":"Record","channel":"default","arguments":[],"n":1.0,"big":12345678901234567890}';
  await redis.call('LPUSH', keyspace.claimed('gone:1:x', 0), raw);
  assert.equal(await lib.recovery.call(config), 1);
  assert.deepEqual(await ready(redis), [raw]);
});

test('recovery leaves the node that the caller knows to be alive', async () => {
  const { config, redis } = await boot();
  await redis.call('LPUSH', keyspace.claimed(config.identity, 0), envelope('mine'));
  assert.equal(await lib.recovery.call(config, [], { except: config.identity }), 0);
  assert.equal(await lib.recovery.call(config, [config.identity]), 1);
});

test('requeue publishes the job before it removes it', async () => {
  const { config, redis } = await boot();
  await new Publisher(config).publish({ task: 'Record', arguments: [1], id: 'j', run_at: Date.now() / 1000 + 60 });
  const [job] = await new PlannedTasks(config).tasks();
  config.publishInterceptors.use(() => { throw new Error('refused'); });
  await assert.rejects(job.requeue(), /refused/);
  assert.equal(await redis.call('ZCARD', keyspace.PLANNED), 1, 'a failure keeps the job');
  config.publishInterceptors.clear();
  config.publishInterceptors.use(() => null);
  assert.equal(await job.requeue(), null);
  assert.equal(await redis.call('ZCARD', keyspace.PLANNED), 1, 'a dropped publication keeps the job');
  config.publishInterceptors.clear();
  assert.equal(await job.requeue(), 'j');
  assert.equal(await redis.call('ZCARD', keyspace.PLANNED), 0);
});
