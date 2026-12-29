'use strict';

// A job that ends its server or its worker each time comes back `maxCrashes` times, and the jobs that ran next to it never pay
// for it. The rules are in the scripts, which are those of the Ruby version, and crash_limit_test.rb checks them there. Here is
// what Node.js does with them.
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const os = require('node:os');
const path = require('node:path');
const { spawn } = require('node:child_process');
const { setup, teardown, recorder, observer, runEngine, waitFor, REDIS_URL } = require('./helpers');
const { writeBeat, withBeatInterval } = require('./support/liveness');
const { LossyRedis } = require('./support/lossy_redis');
const { FakeEngine } = require('./support/fake_engine');
const { Counted, Marked } = require('./support/jobs');
const { Deadly, Long } = require('./support/deadly');
const { Blueprint, Conductor, DiscardedTasks, recovery } = require('../lib');
const { Claim } = require('../lib/claim');
const { Engine } = require('../lib/engine');
const { ConfigurationError } = require('../lib/errors');
const { register } = require('../lib/task');
const { sleep } = require('../lib/utilities');
const keyspace = require('../lib/keyspace');

const SUPPORT = path.join(__dirname, 'support');
const BIN = path.join(__dirname, '..', 'bin', 'solid-jobs-node');
const CHANNEL = keyspace.channel('default');

let config;
let redis;
let file;
let servers;
let closing;

async function boot(options = {}) {
  config = await setup({ concurrency: 1 });
  Object.assign(config, {
    requires: [path.join(SUPPORT, 'jobs.js')], logger: recorder(), instrumenter: observer(), pollIntervalAverage: 0.1, ...options,
  });
  redis = await config.connect();
}

test.beforeEach(async () => {
  servers = 0;
  closing = [];
  file = path.join(fs.mkdtempSync(path.join(os.tmpdir(), 'sj-crashes-')), 'marks');
  fs.writeFileSync(file, '');
  await boot();
});

test.afterEach(async () => {
  for (const close of closing.reverse()) await close();
  await teardown();
  fs.rmSync(path.dirname(file), { recursive: true, force: true });
});

const marks = () => fs.readFileSync(file, 'utf8').split('\n').filter(Boolean);
const events = (name) => config.instrumenter.events.filter(([event]) => event === name).map(([, payload]) => payload);
const logged = (pattern) => config.logger.lines.filter((line) => pattern.test(line)).length;
const ready = async () => (await redis.call('LRANGE', CHANNEL, 0, -1)).map((raw) => JSON.parse(raw).id);
const discarded = async () => (await redis.call('ZRANGE', keyspace.DISCARDED, 0, -1)).map((raw) => JSON.parse(raw));
const abandoned = async () => (await discarded()).map((job) => [job.id, job.crash_count]);
const crashes = (id) => redis.call('HVALS', keyspace.crashes(id));
const held = async (identity) => (await redis.call('HVALS', keyspace.claims(identity))).map((raw) => JSON.parse(raw));

const push = async (...ids) => {
  for (const id of ids) await redis.call('LPUSH', CHANNEL, JSON.stringify({ id, task: 'Marked', channel: 'default', arguments: [file, id] }));
};

// A server without a beat, on another host: Recovery takes it for dead. Its workers have taken the first jobs.
async function serverWith(jobs, options = {}) {
  servers += 1;
  const identity = `elsewhere:1:server${servers}`;
  const records = [];
  for (let worker = 0; worker < jobs; worker += 1) {
    const record = await new Claim(config, { identity, processorId: worker, ...options }).next();
    if (record) records.push(record);
  }
  return records;
}

async function crash(jobs = 1) {
  const ids = (await serverWith(jobs)).map(({ id }) => id);
  await recovery.call(config);
  return ids;
}

function other(redisUrl) {
  const blueprint = Object.assign(new Blueprint({ redisUrl, concurrency: 1 }), { logger: config.logger, instrumenter: config.instrumenter });
  closing.push(() => blueprint.close());
  return blueprint;
}

async function relayed() {
  const relay = await LossyRedis.open(REDIS_URL);
  closing.push(() => relay.close());
  return relay;
}

async function serve(blueprint = config) {
  const server = await new Conductor(blueprint, { stopGrace: 0.5 }).start();
  closing.push(() => server.stop());
  return server;
}

test('a job that ends its server each time is abandoned after three returns, with its data', async () => {
  const fields = '"id":"poison","task":"Marked","channel":"default","arguments":[1.0,12345678901234567890,[],{}]';
  await redis.call('LPUSH', CHANNEL, `{${fields}}`);
  for (let count = 1; count <= 3; count += 1) {
    assert.deepEqual(await crash(), ['poison']);
    assert.deepEqual(await redis.call('LRANGE', CHANNEL, 0, -1), [`{${fields}}`]);
  }
  const [last] = await serverWith(1);
  const before = Date.now();
  assert.equal(await recovery.call(config), 0);

  assert.deepEqual(await ready(), []);
  const [raw] = await redis.call('ZRANGE', keyspace.DISCARDED, 0, -1);
  const { last_failed_ms: now } = JSON.parse(raw);
  assert.ok(now >= before);
  const reason = 'its server has ended 4 times while it was running';
  assert.equal(raw, `{${fields},"first_failed_ms":${now},"failure_count":0,"exception_type":"SolidJobs::TooManyCrashes",`
    + `"exception_message":"${reason}","last_failed_ms":${now},"crash_count":4}`);
  assert.deepEqual((await redis.call('KEYS', 'solid_jobs:*')).filter((key) => !key.startsWith(keyspace.PUBLICATION_PREFIX)), [keyspace.DISCARDED]);

  const where = {
    job_id: 'poison', queue: 'default', job_class: 'Marked', node_id: 'elsewhere:1:server4', reservation_id: last.claimToken,
    attempt: 4, worker_id: 0, thread_id: 0,
  };
  assert.deepEqual(events('job.crashed').map((event) => [event.crashes, event.abandoned]), [[1, false], [2, false], [3, false], [4, true]]);
  assert.deepEqual(events('job.crashed').at(-1), { ...where, crashes: 4, max_crashes: 3, jobs_in_progress: 1, abandoned: true });
  assert.deepEqual(events('job.dead'), [{ ...where, error_class: 'SolidJobs::TooManyCrashes', error_message: reason }]);
  assert.equal(events('job.recovered').length, 3);
  assert.equal(logged(/^error SolidJobs has abandoned job poison \(Marked\): its server has ended 4 times/), 1);

  // Published again, it has all its attempts again.
  await new DiscardedTasks(config).requeueAll();
  assert.deepEqual([await crash(), await crash(), await crash(), await ready()], [['poison'], ['poison'], ['poison'], ['poison']]);
});

test('the discarded tasks keep their limits, and a crash counts for three days', async () => {
  const add = (id, age) => redis.call('ZADD', keyspace.DISCARDED, Date.now() / 1000 - age, JSON.stringify({ id }));
  await push('job');
  await crash();
  const left = await redis.call('PTTL', keyspace.crashes('job'));
  assert.ok(left > 71 * 3_600_000 && left <= 72 * 3_600_000, left);

  await boot({ maxCrashes: 0, discardedRetention: 60 });
  await push('first', 'second');
  await add('old', 61);
  await add('recent', 30);
  await crash();
  assert.deepEqual((await discarded()).map(({ id }) => id), ['recent', 'first']);
  config.discardedLimit = 1;
  await crash();
  assert.deepEqual((await discarded()).map(({ id }) => id), ['second']);
});

test('the number of returns is a setting', async () => {
  for (const [limit, returns] of [[0, 0], [1, 1], [null, 6]]) {
    await boot({ maxCrashes: limit });
    await push('poison');
    for (let count = 0; count < returns; count += 1) await crash();
    assert.deepEqual(await ready(), ['poison'], `maxCrashes: ${limit}`);
    await crash();
    assert.deepEqual(await abandoned(), limit === null ? [] : [['poison', limit + 1]]);
  }
  for (const value of [-1, 1.5, '3', undefined, NaN]) assert.throws(() => { config.maxCrashes = value; }, ConfigurationError);
  assert.equal(new Blueprint().maxCrashes, 3);
  assert.equal(Blueprint.fromSnapshot(Object.assign(new Blueprint(), { maxCrashes: null }).snapshot()).maxCrashes, null);
});

test('a recovery whose reply is lost counts the crash once', async () => {
  const relay = await relayed();
  const distant = other(relay.url);
  await push('poison');
  for (let count = 1; count <= 4; count += 1) {
    await serverWith(1);
    const lost = relay.loseReply('ended_with');
    await recovery.call(distant);
    assert.equal(lost.hits, 1);
    if (count < 4) assert.deepEqual([(await crashes('poison')).length, await ready()], [count, ['poison']]);
  }
  assert.deepEqual([await abandoned(), await ready()], [[['poison', 4]], []]);
  assert.deepEqual(events('job.crashed').map((event) => event.crashes), [1, 2, 3, 4]);
});

test('jobs that were running together are not abandoned, they run alone', async () => {
  await push('a', 'b', 'c');
  for (let count = 0; count < 3; count += 1) assert.equal((await crash(3)).length, 3);
  assert.deepEqual([(await ready()).sort(), await abandoned()], [['a', 'b', 'c'], []]);

  const identity = 'elsewhere:1:next';
  const workers = [0, 1].map((processorId) => new Claim(config, { identity, processorId }));
  const first = await workers[0].next();
  assert.equal(logged(new RegExp(`^warn SolidJobs lets job ${first.id} \\(Marked\\) run alone`)), 1);
  assert.equal(await workers[1].next(), null);
  // The acknowledgement leaves with the next reservation.
  await workers[0].deferAck(first, () => {});
  const second = await workers[0].next();
  assert.deepEqual([await workers[1].next(), await second.requeue()], [null, true]);
  assert.equal((await workers[1].next()).id, second.id);
});

test('a job that waits to run alone lets the others end', async () => {
  await push('a', 'b');
  for (let count = 0; count < 3; count += 1) await crash(2);
  await push('fresh');
  await redis.call('LMOVE', CHANNEL, CHANNEL, 'LEFT', 'RIGHT'); // it is the next one
  const workers = [0, 1].map((processorId) => new Claim(config, { identity: 'elsewhere:1:next', processorId }));
  const fresh = await workers[0].next();
  assert.deepEqual([fresh.id, await workers[1].next(), await workers[1].next()], ['fresh', null, null]);
  assert.equal(logged(/run alone/), 1);
  await fresh.complete();
  assert.ok(['a', 'b'].includes((await workers[1].next()).id));
  assert.equal(await workers[0].next(), null);
});

test('a server that also works for SolidEngine needs seven crashes more', async () => {
  Object.assign(config, { backends: { engine: { adapter: 'solid_engine', url: 'unix:///nowhere' } }, channelBackends: { fast: 'engine' } });
  config.channels = ['default', 'fast'];
  const local = Blueprint.fromSnapshot(config.snapshot());
  closing.push(() => local.close());
  assert.equal(local.mixed, true);
  await push('poison');
  for (let count = 1; count <= 11; count += 1) {
    await new Claim(local, { identity: `elsewhere:1:mixed${count}`, processorId: 0 }).next();
    assert.deepEqual(await abandoned(), []);
    await recovery.call(config);
  }
  assert.deepEqual(await abandoned(), [['poison', 11]]);
});

test('a server that was cut off from Redis withdraws the crash that has not happened', async () => {
  register(Marked);
  await Marked.enqueue(file, 'slow', 'wait', 400);
  const [id] = await ready();
  await runEngine(config, async () => {
    if (marks().length === 0) return false;
    if (events('job.crashed').length === 0) {
      await recovery.call(config);
      assert.equal((await crashes(id)).length, 1);
    }
    return logged(/rejected stale completion/) === 1 && (await crashes(id)).length === 0;
  });
});

test('a server that stops after it was cut off withdraws the crash too, if Redis lets it', async () => {
  const relay = await relayed();
  relay.refuse('HDEL', 'ERR not now');
  const distant = other(relay.url);
  await distant.connect();
  const engine = new Engine(distant, { identity: 'host:1:cut', processorId: 0 });
  await push('job');
  for (const counted of [['1'], []]) {
    const claim = await engine.retrieve();
    await recovery.call(config);
    await engine.requeue(claim);
    assert.deepEqual([await ready(), await crashes('job')], [['job'], counted]);
    await redis.call('DEL', keyspace.crashes('job'));
  }
  assert.equal(logged(/rejected stale requeue/), 2);

  // Nobody waits for the withdrawal of a completion: an error of Redis must not end the worker either.
  const refusal = relay.refuse('HDEL', 'ERR not now');
  engine.acknowledged(await engine.retrieve(), false);
  await waitFor(() => refusal.hits === 1);
  await sleep(50);
});

test('the jobs of a program that takes them itself are not counted: it has no beat and looks dead while it works', async () => {
  await push('job');
  for (let count = 0; count < 6; count += 1) {
    const claim = await config.backendAdapter('redis').claim('default');
    assert.deepEqual([claim.id, await recovery.call(config)], ['job', 1]);
    config.backendAdapter('redis').close(); // the next one is another program
  }
  assert.deepEqual([await ready(), await redis.call('KEYS', 'solid_jobs:crashes:*')], [['job'], []]);
});

test('Redis may refuse to count the crashes', async () => {
  await redis.call('ACL', 'SETUSER', 'server', 'reset', 'on', '>secret', '+@all', '~solid_jobs:[^c]*', '~solid_jobs:ch*');
  closing.push(async () => (await config.connect()).call('ACL', 'DELUSER', 'server'));
  const limited = other(REDIS_URL.replace('//', '//server:secret@'));
  await limited.connect();
  await push('poison');
  for (let count = 0; count < 6; count += 1) {
    await new Claim(limited, { identity: `elsewhere:1:limited${count}`, processorId: 0 }).next();
    assert.equal(await recovery.call(limited), 1);
  }
  assert.deepEqual(await ready(), ['poison']);
  assert.equal(logged(/^warn SolidJobs cannot count the crashes of its jobs, because Redis refuses the keys solid_jobs:crashes:\*/), 6);
});

// --- A worker that ends by itself ------------------------------------------------------------------------------------------

test('a job that ends its worker each time is abandoned, and the server goes on', async () => {
  config.concurrency = 2;
  const server = await serve();
  await Marked.enqueue(file, 'long', 'wait', 2500);
  await waitFor(() => marks().length === 1);
  const poison = await Marked.enqueue(file, 'poison', 'quit');
  await waitFor(async () => (await abandoned()).length === 1);

  assert.deepEqual([await abandoned(), marks()], [[[poison, 4]], ['long', 'poison', 'poison', 'poison', 'poison']]);
  assert.deepEqual(events('job.crashed').map((event) => [event.job_id, event.crashes, event.jobs_in_progress]), [1, 2, 3, 4].map((n) => [poison, n, 1]));
  assert.deepEqual(events('job.dead').map((event) => [event.job_id, event.node_id]), [[poison, config.identity]]);
  await Marked.enqueue(file, 'after');
  await waitFor(() => marks().includes('after'));
  await waitFor(async () => (await redis.call('KEYS', '*:claims')).length === 0);
  assert.deepEqual([marks().filter((line) => line === 'long').length, server.stats().restarts, server.running()], [1, 4, true]);
  assert.deepEqual(await redis.call('KEYS', 'solid_jobs:crashes:*'), []);
});

test('a job that its worker had only reserved ahead does not count', async () => {
  config.prefetch = true;
  await Marked.enqueue(file, 'poison', 'leave');
  const ahead = await Marked.enqueue(file, 'ahead');
  await serve();
  await waitFor(async () => (await held(config.identity)).some((claim) => claim.behind));
  fs.writeFileSync(`${file}.leave`, '');
  await waitFor(async () => (await abandoned()).length === 1);
  assert.deepEqual(marks(), ['poison', 'ahead', 'poison', 'poison', 'poison']);
  const about = (name) => events(name).filter((event) => event.job_id === ahead).length;
  assert.deepEqual([about('job.crashed'), about('job.recovered')], [0, 1]);
});

test('a worker is replaced once Redis answers again', async () => {
  const relay = await relayed();
  const { target } = relay;
  const distant = other(relay.url);
  distant.requires = config.requires;
  distant.instrumenter = {
    instrument(name, payload) {
      config.instrumenter.instrument(name, payload);
      if (name !== 'worker.degraded') return;
      relay.target = new URL('redis://127.0.0.1:1/0'); // nobody listens there
      for (const socket of relay.sockets) socket.destroy();
    },
  };
  const server = await serve(distant);
  const id = await Marked.enqueue(file, 'job', 'exit');
  await waitFor(() => logged(/could not give back the jobs of worker 0, trying again/) === 1);
  await sleep(1200); // it tries again each second
  assert.deepEqual([marks().length, server.running(), logged(/could not give back the jobs/)], [1, true, 1]);
  relay.target = target;
  await waitFor(() => marks().length === 2);
  assert.deepEqual(events('job.crashed').map((event) => [event.job_id, event.crashes]), [[id, 1]]);
});

// --- What is no crash of the job --------------------------------------------------------------------------------------------

test('the jobs that a stop has to interrupt are not counted', async () => {
  config.shutdownTimeout = 0.3;
  const server = await serve();
  const id = await Marked.enqueue(file, 'long', 'wait', 60_000);
  await waitFor(() => marks().length === 1);
  const stopping = server.stop();
  await waitFor(async () => (await held(config.identity))[0]?.stopping);
  await stopping;
  redis = await config.connect();
  assert.deepEqual([await ready(), await redis.call('KEYS', 'solid_jobs:crashes:*'), events('job.crashed')], [[id], [], []]);
});

test('the job of a worker that has ended just before the stop is counted', async () => {
  let stopped = null;
  let server = null;
  config.instrumenter = {
    events: config.instrumenter.events,
    instrument(name, payload) {
      this.events.push([name, payload]);
      if (name === 'worker.degraded') stopped = server.stop(); // before another worker takes its place
    },
  };
  server = await serve();
  const id = await Marked.enqueue(file, 'job', 'exit');
  await waitFor(() => stopped !== null);
  await stopped;
  redis = await config.connect();
  assert.deepEqual([await ready(), await crashes(id), marks()], [[id], ['1'], ['job']]);
  assert.deepEqual(events('job.crashed').map((event) => [event.job_id, event.jobs_in_progress]), [[id, 1]]);
});

test('a stop leaves the worker that has taken the place of another one its job', async () => {
  const server = await serve();
  await Marked.enqueue(file, 'first', 'exit');
  await waitFor(() => marks().length === 2);
  await Marked.enqueue(file, 'long', 'wait', 600);
  await waitFor(() => marks().includes('long'));
  await server.stop();
  redis = await config.connect();
  assert.deepEqual([marks(), await ready(), logged(/rejected stale/)], [['first', 'first', 'long'], [], 0]);
});

test('the end of a worker of SolidEngine leaves the worker of Redis with the same number its job', async () => {
  const engine = await FakeEngine.open();
  closing.push(() => engine.close());
  Object.assign(config, {
    channels: ['default', 'engine'], backends: { engine: { adapter: 'solid_engine', url: engine.url } }, channelBackends: { engine: 'engine' },
  });
  const server = await serve();
  await Marked.enqueue(file, 'long', 'wait', 1000);
  await waitFor(() => marks().includes('long'));
  const elsewhere = Marked.withOptions({ channel: 'engine' });
  await elsewhere.enqueue(file, 'ends', 'exit');
  await waitFor(() => events('worker.degraded').length === 1);
  await elsewhere.enqueue(file, 'next');
  await waitFor(() => marks().includes('next')); // another worker has taken its place
  await server.stop();
  redis = await config.connect();
  assert.deepEqual([marks().filter((line) => line === 'long'), await ready(), events('job.crashed'), logged(/rejected stale/)], [['long'], [], [], 0]);
});

test('a stop goes on when Redis refuses its marks', async () => {
  const relay = await relayed();
  relay.refuse('claim["stopping"] = true', 'ERR not now');
  const server = await serve(other(relay.url));
  await server.stop();
  assert.equal(logged(/^warn SolidJobs could not tell Redis that this server stops: RedisCommandError: ERR not now/), 1);
});

test('the jobs of a server whose start fails are not counted', async (t) => {
  config.concurrency = 2;
  const id = await Marked.enqueue(file, 'long', 'wait', 60_000);
  const { startWorker } = Conductor.prototype;
  t.mock.method(Conductor.prototype, 'startWorker', async function (slot) {
    if (slot.processorId === 0) return startWorker.call(this, slot);
    await waitFor(() => marks().length === 1);
    throw new Error('it does not start');
  });
  await assert.rejects(new Conductor(config, { stopGrace: 0.5 }).start(), /it does not start/);
  redis = await config.connect();
  await redis.call('DEL', keyspace.node(config.identity));
  assert.equal(await recovery.call(config, [config.identity]), 1);
  assert.deepEqual([await ready(), await redis.call('KEYS', 'solid_jobs:crashes:*')], [[id], []]);
});

// A second attempt waits for the acknowledgement of the job before it, so that only one of the two can be the cause.
test('the claims say which job runs while others are reserved ahead', async () => {
  config.prefetch = true;
  register(Counted);
  const seen = {};
  Counted.whileRunning = async (key) => {
    await sleep(100); // the reservation of the next one arrives
    seen[key] = await held('host:1:engine');
  };
  closing.push(() => { Counted.whileRunning = null; });
  const ids = {};
  for (const key of ['first', 'second', 'again', 'last']) ids[key] = await Counted.enqueue(key);
  await redis.call('HSET', keyspace.ATTEMPTS, ids.again, 1);
  await runEngine(config, (engine) => Object.keys(seen).length === 4 && engine.job === null);

  const running = Object.fromEntries(Object.entries(seen).map(([key, claims]) => {
    const tokens = claims.map((claim) => claim.claim_token);
    return [key, claims.filter((claim) => !tokens.includes(claim.behind)).map((claim) => claim.task_id)];
  }));
  assert.deepEqual(running, { first: [ids.first], second: [ids.second], again: [ids.again], last: [ids.last] });
  const names = config.instrumenter.events.map(([name, payload]) => `${name} ${payload.job_id}`);
  assert.ok(names.indexOf(`job.acknowledged ${ids.second}`) < names.indexOf(`job.started ${ids.again}`), 'the second attempt has not waited');
});

// --- Other parts, and real servers ------------------------------------------------------------------------------------------

test('the scheduler tells the application what it has done', async () => {
  await withBeatInterval(0.05, async () => {
    await push('poison');
    for (let count = 0; count < 3; count += 1) await crash();
    await serverWith(1);
    await writeBeat(redis, 'elsewhere:1:server4', { silence: 59 });
    await serve();
    await waitFor(() => events('job.dead').length === 1);
  });
  assert.deepEqual([events('job.crashed').at(-1).node_id, logged(/has abandoned job poison/)], ['elsewhere:1:server4', 1]);
});

async function serveUntilTheEnd(...options) {
  const env = { ...process.env, REDIS_URL };
  for (let deaths = 0, done = false; ; deaths += 1) {
    assert.ok(deaths <= 4, `${deaths} servers have ended`);
    const child = spawn(process.execPath, [BIN, '-r', path.join(SUPPORT, 'deadly.js'), ...options], { env, stdio: 'ignore' });
    let status = null;
    const ended = new Promise((resolve) => child.once('exit', (code, signal) => resolve(signal ?? code)));
    ended.then((value) => { status = value; });
    await waitFor(async () => {
      done = await redis.call('GET', 'test:deadly:ended') === '1' && (await abandoned()).length === 1;
      return done || status !== null;
    }, { timeout: 30_000 });
    if (done) child.kill('SIGTERM');
    assert.equal(await ended, done ? 0 : 'SIGKILL');
    if (done) return deaths;
    // As if their last beat were old.
    for (const identity of await redis.call('SMEMBERS', keyspace.NODES)) await redis.call('DEL', keyspace.node(identity));
  }
}

test('a job that kills its server is abandoned and the others end', async () => {
  const long = await Long.enqueue(3000);
  const deadly = await Deadly.enqueue();
  assert.equal(await serveUntilTheEnd('-c', '2'), 4);
  assert.deepEqual(await abandoned(), [[deadly, 4]]);
  assert.deepEqual([await redis.call('GET', 'test:deadly:together'), await redis.call('GET', 'test:deadly:alone')], ['3', '1']);
  assert.deepEqual([await redis.call('KEYS', 'solid_jobs:node:*'), await crashes(long)], [[], ['2', '2', '2']]);
});

test('a job that was reserved ahead each time that its server was killed is not counted', async () => {
  const deadly = await Deadly.enqueue();
  const ahead = await Long.enqueue(10);
  assert.equal(await serveUntilTheEnd('-c', '1', '--prefetch'), 4);
  assert.deepEqual([await abandoned(), await redis.call('GET', 'test:deadly:started'), await crashes(ahead)], [[[deadly, 4]], '1', []]);
});
