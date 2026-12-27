'use strict';

// Recovery gives back the jobs of the servers that are gone, not those of a server that Redis has not heard for a moment.
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const os = require('node:os');
const path = require('node:path');
const { setup, teardown, recorder, observer, waitFor, REDIS_URL } = require('./helpers');
const { writeBeat, writeLastingBeat, withBeatInterval } = require('./support/liveness');
const { LossyRedis } = require('./support/lossy_redis');
const { Marked, Record } = require('./support/jobs');
const { Blueprint, Conductor, QuarantinedTasks, recovery } = require('../lib');
const { Claim } = require('../lib/claim');
const { Timer } = require('../lib/timer');
const { sleep } = require('../lib/utilities');
const keyspace = require('../lib/keyspace');

const JOBS_FILE = path.join(__dirname, 'support', 'jobs.js');
const DEAD = `${os.hostname()}:999999:dead`;
const FAR = 'other-host:1:dead';

// What a claimed list can hold instead of a job, with the reason given in the quarantine.
const UNREADABLE = [
  ['{broken', 'invalid_json'],
  ['', 'invalid_json'],
  [Buffer.from([0xff, 0xfe]), 'invalid_json'],
  ['{"id":"line","channel":"default","arguments":["a\nb"]}', 'invalid_json'],
  ['[1]', 'not_an_object'],
  ['{"channel":"default"}', 'missing_id'],
  ['{"id":"lost"}', 'missing_channel'],
  ['{"id":"list","channel":["default"]}', 'missing_channel'],
];

let config;
let redis;
let file;
let closing;

test.beforeEach(async () => {
  config = await setup({ concurrency: 1 });
  Object.assign(config, { requires: [JOBS_FILE], logger: recorder(), instrumenter: observer() });
  redis = await config.connect();
  file = path.join(fs.mkdtempSync(path.join(os.tmpdir(), 'sj-recovery-')), 'marks');
  fs.writeFileSync(file, '');
  closing = [];
});

test.afterEach(async () => {
  for (const close of closing.reverse()) await close();
  await teardown();
  fs.rmSync(path.dirname(file), { recursive: true, force: true });
});

const marks = () => fs.readFileSync(file, 'utf8').split('\n').filter(Boolean);
const text = (raw) => Buffer.from(raw).toString('latin1');
const ids = async (list) => (await redis.call('LRANGE', list, 0, -1)).map((raw) => JSON.parse(raw).id);
const readyIds = () => ids(keyspace.channel('default'));
const claimed = () => redis.call('KEYS', `${keyspace.PREFIX}:node:*:claimed:*`);
const warned = (pattern) => config.logger.lines.some((line) => pattern.test(line));

// A job that this server has taken and not finished.
async function claimOf(identity, id, { executor = 0, channel = 'default' } = {}) {
  const job = { id, task: 'Marked', arguments: [file, id], channel };
  await redis.call('LPUSH', keyspace.claimed(identity, executor), JSON.stringify(job));
}

// The configuration of another server, which can reach Redis at another address.
function other(redisUrl = REDIS_URL) {
  const blueprint = new Blueprint({ redisUrl, concurrency: 1 });
  Object.assign(blueprint, { requires: [JOBS_FILE], logger: config.logger, pollIntervalAverage: 0.05 });
  closing.push(() => blueprint.close());
  return blueprint;
}

async function serve(blueprint) {
  const server = await new Conductor(blueprint, { stopGrace: 0.5 }).start();
  closing.push(() => server.stop());
  return server;
}

// The same Redis, with a user that cannot run one command.
async function restricted(rule) {
  await redis.call('ACL', 'SETUSER', 'server', 'reset', 'on', '>secret', '~*', '&*', '+@all', rule);
  closing.push(async () => (await config.connect()).call('ACL', 'DELUSER', 'server'));
  return other(REDIS_URL.replace('//', '//server:secret@'));
}

async function relayed() {
  const relay = await LossyRedis.open(REDIS_URL);
  closing.push(() => relay.close());
  return relay;
}

function cut(relay) {
  const { target } = relay;
  relay.target = new URL('redis://127.0.0.1:1/0'); // nobody listens there
  for (const socket of relay.sockets) socket.destroy();
  return () => { relay.target = target; };
}

// The scheduler of a server without its other parts.
async function runScheduler(blueprint, work) {
  let stopped = false;
  const running = new Timer(blueprint).run(() => stopped);
  try {
    await work();
  } finally {
    stopped = true;
    await running;
  }
}

test('a server whose process is not visible is gone after three beats', async () => {
  await claimOf(DEAD, 'job');
  for (const [silence, recovered] of [[0, 0], [14, 0], [16, 1]]) {
    await writeBeat(redis, DEAD, { silence });
    assert.equal(await recovery.call(config), recovered, `silent for ${silence} s`);
  }
  assert.deepEqual(await readyIds(), ['job']);
});

test('a server of this host whose process runs is only gone with its beat', async () => {
  const running = `${os.hostname()}:${process.pid}:running`;
  await claimOf(running, 'job');
  await writeBeat(redis, running, { silence: 59 });
  assert.equal(await recovery.call(config), 0);
  await redis.call('DEL', keyspace.node(running));
  assert.equal(await recovery.call(config), 1);
});

test('the clocks of the hosts do not matter', async () => {
  await claimOf('other-host:1:late', 'late');
  await claimOf('other-host:1:early', 'early');
  await claimOf(DEAD, 'gone');
  await writeBeat(redis, 'other-host:1:late', { late: 120 });
  await writeBeat(redis, 'other-host:1:early', { late: -120 });
  await writeBeat(redis, DEAD, { silence: 16, late: -120 });
  assert.equal(await recovery.call(config), 1);
  assert.deepEqual(await readyIds(), ['gone']);
});

test('a beat without an expiry does not last for ever', async () => { // the connection was cut within the first beat
  for (const [identity, silence] of [['other-host:1:recent', 0], ['other-host:1:old', 61]]) {
    await claimOf(identity, identity);
    await redis.call('HSET', keyspace.node(identity), 'beat', Date.now() / 1000 - silence);
  }
  assert.equal(await recovery.call(config), 1);
  assert.deepEqual(await readyIds(), ['other-host:1:old']);
});

test('servers that were cut from Redis keep their jobs', async () => {
  const relay = await relayed();
  await withBeatInterval(0.5, async () => {
    const servers = [await serve(other(relay.url)), await serve(other(relay.url))];
    for (const name of ['a', 'b']) await Marked.enqueue(file, name, 'wait', 4000);
    await waitFor(() => marks().length === 2);
    const restore = cut(relay);
    await sleep(300);
    for (const { identity } of servers) await redis.call('DEL', keyspace.node(identity));
    restore();
    await waitFor(async () => (await claimed()).length === 0 && (await readyIds()).length === 0);
    assert.deepEqual(marks().sort(), ['a', 'b']);
  });
});

test('a scheduler waits for three beats before it judges the others, also after an outage', async () => {
  const relay = await relayed();
  const blueprint = other(relay.url);
  await writeLastingBeat(redis, blueprint.identity);
  await claimOf(FAR, 'first');
  await withBeatInterval(0.3, async () => {
    const started = performance.now();
    await runScheduler(blueprint, async () => {
      await waitFor(async () => (await readyIds()).length === 1);
      assert.ok(performance.now() - started >= 900, `${performance.now() - started} ms`);
      const restore = cut(relay);
      await waitFor(() => warned(/poll failed/));
      await claimOf(FAR, 'second');
      const restored = performance.now();
      restore();
      await waitFor(async () => (await readyIds()).length === 2);
      assert.ok(performance.now() - restored >= 900, `${performance.now() - restored} ms`);
    });
  });
});

// The clock of Redis has jumped, or it has started again on an old copy.
test('a scheduler gives a beat that has vanished the time to come back', async () => {
  const blueprint = other();
  await writeLastingBeat(redis, blueprint.identity);
  await writeBeat(redis, FAR);
  await claimOf(FAR, 'running');
  await claimOf(DEAD, 'abandoned');
  await withBeatInterval(0.3, () => runScheduler(blueprint, async () => {
    await waitFor(async () => (await readyIds()).length === 1); // it judges the others from now on
    await redis.call('DEL', keyspace.node(FAR));
    await sleep(500);
    await writeBeat(redis, FAR);
    await sleep(700);
    assert.deepEqual(await readyIds(), ['abandoned']);
    await redis.call('DEL', keyspace.node(FAR));
    const vanished = performance.now();
    await waitFor(async () => (await readyIds()).length === 2);
    assert.ok(performance.now() - vanished >= 900, `${performance.now() - vanished} ms`);
  }));
});

test('a server that dies while a scheduler looks on is gone as soon as its beat has expired', async () => {
  const silentSince = new Map();
  const look = async (silence) => {
    await writeBeat(redis, FAR, { silence });
    if (silence >= 60) await redis.call('DEL', keyspace.node(FAR));
    return recovery.call(config, [], { silentSince });
  };
  await claimOf(FAR, 'job');
  await withBeatInterval(0.1, async () => {
    assert.deepEqual([await look(31), await look(4), await look(60)], [0, 0, 0], 'it has beaten in between');
    await look(4);
    await look(31);
    await sleep(300);
    assert.deepEqual([await look(59), await look(60), await readyIds()], [0, 1, ['job']]);
    await recovery.call(config, [], { silentSince });
    assert.equal(silentSince.size, 0);
  });
});

test('a scheduler whose own beat does not arrive judges nobody', async () => {
  const blueprint = other();
  await claimOf(FAR, 'abandoned');
  await withBeatInterval(0.1, () => runScheduler(blueprint, async () => {
    await sleep(1000);
    assert.deepEqual(await readyIds(), []);
    await writeLastingBeat(redis, blueprint.identity);
    await waitFor(async () => (await readyIds()).length === 1);
  }));
});

test('a scheduler never takes back the jobs of its own server', async () => {
  const blueprint = other();
  await claimOf(blueprint.identity, 'mine');
  await claimOf(FAR, 'abandoned');
  await writeLastingBeat(redis, blueprint.identity);
  await withBeatInterval(0, () => runScheduler(blueprint, async () => {
    await waitFor(async () => (await readyIds()).length === 1);
    await redis.call('DEL', keyspace.node(blueprint.identity)); // a suspended process
    await sleep(300);
  }));
  assert.deepEqual(await readyIds(), ['abandoned']);
  assert.deepEqual(await claimed(), [keyspace.claimed(blueprint.identity, 0)]);
});

test('a start leaves the servers of the other hosts to its scheduler', async () => { // they have no beat after an outage
  await claimOf(FAR, 'far');
  await claimOf(DEAD, 'near');
  await serve(Object.assign(other(), { pollIntervalAverage: 3600 }));
  await waitFor(() => marks().length === 1);
  await sleep(300);
  assert.deepEqual(marks(), ['near']);
  assert.deepEqual(await ids(keyspace.claimed(FAR, 0)), ['far']);
  assert.equal(await recovery.call(config), 1);
});

test('a start takes back the jobs left by a previous server of this process', async () => {
  const blueprint = other();
  await claimOf(blueprint.identity, 'left', { executor: 5 });
  await writeBeat(redis, blueprint.identity);
  await serve(blueprint);
  await waitFor(async () => marks().length === 1 && (await claimed()).length === 0);
  assert.deepEqual(marks(), ['left']);
});

test('a stop that gives back its own jobs leaves the other servers alone', async () => {
  const blueprint = Object.assign(other(), { pollIntervalAverage: 3600, shutdownTimeout: 0.1 });
  const server = await serve(blueprint);
  await Marked.enqueue(file, 'endless', 'spin', 60_000);
  await waitFor(() => marks().length === 1);
  await claimOf(FAR, 'running'); // without a beat after an outage
  assert.deepEqual((await server.stop()).map(({ status }) => status), ['terminated']);
  const [job, ...others] = await redis.call('LRANGE', keyspace.channel('default'), 0, -1);
  assert.deepEqual([JSON.parse(job).arguments[1], others.length], ['endless', 0]);
  assert.deepEqual(await ids(keyspace.claimed(FAR, 0)), ['running']);
});

test('an unreadable claim goes to the quarantine, and the others come back', async () => {
  for (const [index, [raw]] of UNREADABLE.entries()) {
    await claimOf(DEAD, `first-${index}`, { executor: index });
    await redis.call('LPUSH', keyspace.claimed(DEAD, index), raw);
    await claimOf(DEAD, `last-${index}`, { executor: index });
  }
  assert.equal(await recovery.call(config), 2 * UNREADABLE.length);
  assert.deepEqual((await readyIds()).sort(), UNREADABLE.flatMap((_, index) => [`first-${index}`, `last-${index}`]).sort());
  assert.deepEqual(await claimed(), []);
  const entries = await new QuarantinedTasks(config).tasks();
  assert.deepEqual(entries.map(({ raw, reason }) => [text(raw), reason]).sort(),
    UNREADABLE.map(([raw, reason]) => [text(raw), reason]).sort());
  assert.equal(config.instrumenter.names().filter((name) => name === 'job.quarantined').length, UNREADABLE.length);
  assert.ok(warned(/moved an entry of \S+ to the quarantine/));
});

test('a job that Redis refuses stays claimed, and the others come back', async () => {
  await redis.call('SET', keyspace.channel('odd'), 'not a list');
  await claimOf(DEAD, 'refused', { channel: 'odd' });
  await claimOf(DEAD, 'free', { executor: 1 });
  await serve(other());
  await waitFor(() => marks().length === 1);
  assert.deepEqual(marks(), ['free']);
  assert.deepEqual(await ids(keyspace.claimed(DEAD, 0)), ['refused']);
  assert.ok(warned(/could not give back the jobs of \S+:claimed:0/));
});

test('a server starts when Redis refuses to judge the other nodes', async () => {
  await claimOf(DEAD, 'left');
  await Marked.enqueue(file, 'runs');
  await serve(await restricted('-pttl'));
  await waitFor(() => marks().length === 1);
  assert.deepEqual(marks(), ['runs']);
  assert.deepEqual(await ids(keyspace.claimed(DEAD, 0)), ['left']);
  assert.ok(warned(/could not give back the jobs of \S+:dead, they stay there: .*NOPERM/));
});

test('a reservation made during the recovery is kept', async () => { // by a server that was only slow
  const owner = new Claim(config, { identity: 'other-host:1:slow', processorId: 0 });
  await Record.enqueue(1);
  const first = await owner.next();
  await Record.enqueue(2);
  let second = null;
  const { execute } = redis;
  redis.execute = async (command, options) => {
    const reply = await execute.call(redis, command, options);
    if (command[1] === recovery.RESTORE_ONE) second ||= await owner.next();
    return reply;
  };
  assert.equal(await recovery.call(config), 1);
  assert.deepEqual(second.envelope.arguments, [2]);
  assert.equal(await first.complete(), false);
  assert.equal(await second.complete(), true, 'the reservation was erased');
  assert.deepEqual(await readyIds(), [first.id]);
  assert.deepEqual(await claimed(), []);
});

test('a lost reply to a restoration gives each job back once', async () => {
  const relay = await relayed();
  const blueprint = Object.assign(other(relay.url), { instrumenter: observer() });
  for (const id of ['a', 'b']) await claimOf(DEAD, id);
  await redis.call('SCRIPT', 'FLUSH');
  const lost = relay.loseReply('redis.call("rpush", ');
  assert.equal(await recovery.call(blueprint), 2);
  assert.equal(lost.hits, 1);
  assert.deepEqual(blueprint.instrumenter.events.map(([name, { job_id: id }]) => [name, id]), [['job.recovered', 'a'], ['job.recovered', 'b']]);
  assert.deepEqual((await readyIds()).sort(), ['a', 'b']);
  assert.deepEqual(await redis.call('KEYS', `${keyspace.PUBLICATION_PREFIX}*`), [], 'a barrier would hold the job back');
  assert.deepEqual(await claimed(), []);
});

test('a job comes back byte for byte', async () => {
  const payloads = [
    '{"task":"Record","id":"numbers","channel":"default","arguments":[12345678901234567,0.30000000000000004,1.0,1e3]}',
    '{"channel":"default","arguments":[[],{"list":[]},{},null],"task":"Record","id":"empty"}',
    '{ "id": "text", "channel": "default", "task": "Record", "arguments": ["\\u00e9/\\/ \u00e9"] }',
    '{"id":"current","channel":"default","task":"Record","arguments":[],"_solid_jobs_publication":"0123456789abcdef"}',
    '{"id":"odd","channel":"default","task":"Record","arguments":[],"_solid_jobs_publication":[1]}',
    Buffer.from('{"id":"bytes","channel":"default","task":"Record","arguments":["\xff"]}', 'latin1'),
  ];
  for (const [index, payload] of payloads.entries()) await redis.call('LPUSH', keyspace.claimed(DEAD, index), payload);
  assert.equal(await recovery.call(config), payloads.length);
  const stored = await redis.execute(['LRANGE', keyspace.channel('default'), 0, -1], { exact: true });
  assert.deepEqual(stored.map(text).sort(), payloads.map(text).sort());
  assert.deepEqual(await redis.call('KEYS', `${keyspace.PUBLICATION_PREFIX}*`), []);
  const claims = new Claim(config, { identity: 'host:1:x', processorId: 0 });
  const taken = [];
  while (taken.length < payloads.length) {
    const record = await claims.next();
    taken.push(record.id);
    assert.equal(await record.complete(), true);
  }
  assert.deepEqual(taken.sort(), ['bytes', 'current', 'empty', 'numbers', 'odd', 'text']);
});
