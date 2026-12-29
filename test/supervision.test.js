'use strict';

// A part of the server that ends by itself is announced and replaced, and what is odd in one job does not end the worker
// of the others.
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const os = require('node:os');
const path = require('node:path');
const { spawn } = require('node:child_process');
const { setup, teardown, observer, recorder, runEngine, waitFor, REDIS_URL } = require('./helpers');
const { FakeEngine } = require('./support/fake_engine');
const { Crasher, Marked, Record } = require('./support/jobs');
const { Backends, Conductor, Task } = require('../lib');
const { Blueprint } = require('../lib/blueprint');
const { emit } = require('../lib/instrumentation');
const liveness = require('../lib/heartbeat');
const keyspace = require('../lib/keyspace');
const settings = require('../lib/settings');
const { register } = require('../lib/task');
const { Timer } = require('../lib/timer');
const { sleep } = require('../lib/utilities');

const SUPPORT = path.join(__dirname, 'support');
const JOBS_FILE = path.join(SUPPORT, 'jobs.js');
const BIN = path.join(__dirname, '..', 'bin', 'solid-jobs-node');
const NOTHING = 'no error, as after process.exit(3)';
let file;
let server;
let engine;

test.beforeEach(() => {
  file = path.join(fs.mkdtempSync(path.join(os.tmpdir(), 'sj-parts-')), 'marks');
  fs.writeFileSync(file, '');
});

test.afterEach(async () => {
  await server?.stop();
  server = null;
  engine?.close();
  engine = null;
  delete process.env.SJ_TEST_LOADS;
  await teardown();
  fs.rmSync(path.dirname(file), { recursive: true, force: true });
});

const marks = () => fs.readFileSync(file, 'utf8').split('\n').filter(Boolean);
const degraded = (config) => config.instrumenter.events.filter(([name]) => name === 'worker.degraded').map(([, payload]) => payload);
const firstLines = (config) => config.logger.lines.map((line) => line.split('\n')[0]);

async function boot(options = {}) {
  const config = await setup({ concurrency: 1 });
  return Object.assign(config, { requires: [JOBS_FILE], logger: recorder(), instrumenter: observer(), pollIntervalAverage: 0.2, ...options });
}

const start = async (config) => { server = await new Conductor(config).start(); };

// `t.mock` gives the original method back at the end of the test. Returns the objects on which it has been called.
function fails(t, prototype, name, call, how) {
  const original = prototype[name];
  const called = [];
  t.mock.method(prototype, name, function (...args) {
    called.push(this);
    if (call(called.length)) return how();
    return original.apply(this, args);
  });
  return called;
}

test('a worker that ends by itself is announced with its job, and another one takes its place', async () => {
  for (const [what, reason, error] of [
    ['exit', NOTHING, {}],
    ['halt', 'ExecutionHalt: a defect', { error_class: 'ExecutionHalt', error_message: 'a defect' }],
  ]) {
    const config = await boot();
    fs.writeFileSync(file, '');
    await start(config);
    const id = await Marked.enqueue(file, 'job', what);
    await waitFor(() => marks().length === 2);
    assert.deepEqual(firstLines(config),
      [`error SolidJobs worker 0 has ended by itself while it was handling job ${id} (Marked), it starts again in 100 ms: ${reason}`]);
    assert.deepEqual(degraded(config), [{
      job_id: id, queue: 'default', job_class: 'Marked', node_id: config.identity, component: 'worker 0', worker_id: 0, thread_id: 0, ...error,
    }]);
    assert.deepEqual([server.running(), server.stats().restarts], [true, 1]);
    assert.deepEqual((await server.stop()).map(({ status }) => status), ['stopped']);
    assert.deepEqual([server.running(), config.logger.lines.length], [false, 1]);
  }
});

test('an error that a job has left to a timer is announced', async () => {
  const config = await boot();
  await start(config);
  const id = await Crasher.enqueue('late');
  await waitFor(async () => Number(await (await config.connect()).call('SCARD', 'test:done')) === 1);
  assert.equal(firstLines(config)[0],
    `error SolidJobs worker 0 has ended by itself while it was handling job ${id} (Crasher), it starts again in 100 ms: Error: thread crash`);
  const [event] = degraded(config);
  assert.deepEqual([event.job_id, event.error_class, event.error_message], [id, 'Error', 'thread crash']);
});

test('a worker of SolidEngine that ends by itself is announced with its job, and another one takes its place', async () => {
  engine = await FakeEngine.open();
  const config = settings.useConfig(new Blueprint({ redisUrl: 'redis://127.0.0.1:1/0', concurrency: 1 }));
  Object.assign(config, {
    backend: 'solid_engine', url: engine.url, requires: [JOBS_FILE], logger: recorder(), instrumenter: observer(), rubyCommand: ['/nonexistent'],
  });
  await start(config);
  for (const [index, [what, reason]] of [['exit', NOTHING], ['halt', 'ExecutionHalt: a defect']].entries()) {
    const id = await Marked.enqueue(file, what, what);
    await waitFor(() => degraded(config).length === index + 1);
    assert.equal(firstLines(config)[index],
      `error SolidJobs worker solid_engine:0 has ended by itself while it was handling job ${id} (Marked), it starts again in 100 ms: ${reason}`);
    assert.deepEqual([degraded(config)[index].job_id, degraded(config)[index].queue], [id, 'default']);
    await Marked.enqueue(file, `after ${what}`);
    await waitFor(() => marks().includes(`after ${what}`));
  }
});

test('a worker that cannot start again says why, and starts once it can', async () => {
  const config = await boot();
  config.requires.push(path.join(SUPPORT, 'may_not_load.js'));
  await start(config);
  process.env.SJ_TEST_LOADS = 'no';
  await Marked.enqueue(file, 'job', 'exit');
  await waitFor(() => config.logger.lines.length === 2);
  assert.equal(firstLines(config)[1],
    'error SolidJobs worker 0 has ended by itself, it starts again in 500 ms: Error: the application no longer loads');
  delete process.env.SJ_TEST_LOADS;
  await waitFor(() => marks().length === 2);
});

test('a worker for which there is no thread is tried again', async (t) => {
  const config = await boot();
  await start(config);
  fails(t, server, 'startWorker', (call) => call === 1, () => { throw new Error('no thread is left'); });
  await Marked.enqueue(file, 'job', 'exit');
  await waitFor(() => marks().length === 2);
  assert.match(firstLines(config)[1], /^error SolidJobs worker 0 has ended by itself, it starts again in 500 ms: Error: no thread is left$/);
});

test('the scheduler and the heartbeat start again', async (t) => {
  const interval = liveness.INTERVAL_MS;
  liveness.INTERVAL_MS = 50;
  t.after(() => { liveness.INTERVAL_MS = interval; });
  const defect = async () => { throw new TypeError('a defect'); };
  const withoutStack = async () => {
    throw Object.defineProperty(new TypeError('a defect'), 'stack', { get() { throw new Error('no stack'); } });
  };
  for (const [name, prototype, method, reason, how, warmIpc = false] of [
    ['scheduler', Timer.prototype, 'run', 'TypeError: a defect', withoutStack],
    ['scheduler', Timer.prototype, 'run', 'no error', async () => {}],
    ['heartbeat', liveness.Heartbeat.prototype, 'beat', 'TypeError: a defect', defect],
    ['heartbeat', liveness.Heartbeat.prototype, 'beat', 'TypeError: a defect', defect, true],
  ]) {
    const config = await boot({ warmIpc });
    // The first beat belongs to the start of the server.
    const first = name === 'heartbeat' ? 2 : 1;
    const called = fails(t, prototype, method, (call) => call === first || call === first + 1, how);
    await start(config);
    await waitFor(() => config.logger.lines.length === 2);
    assert.deepEqual(firstLines(config), [100, 500].map((ms) => `error SolidJobs ${name} has ended by itself, it starts again in ${ms} ms: ${reason}`));
    const error = reason === 'no error' ? {} : { error_class: 'TypeError', error_message: 'a defect' };
    assert.deepEqual(degraded(config), Array(2).fill({ node_id: config.identity, component: name, ...error }));
    assert.equal(server.running(), true);
    const redis = await config.connect();
    if (name === 'scheduler') {
      await Record.enqueueAfter(0.1, 'planned');
      await waitFor(async () => Number(await redis.call('SCARD', 'test:done')) === 1);
    } else {
      const beat = () => redis.call('HGET', keyspace.node(config.identity), 'beat');
      const last = await beat();
      await waitFor(async () => (await beat()) !== last);
      assert.equal(called.at(-1).config.pool === config.pool, warmIpc); // the only connection of the server
    }
    await server.stop();
    assert.deepEqual([server.abandoned, config.logger.lines.length], [[], 2]);
    t.mock.restoreAll();
  }
});

test('a stop does not wait for a part that would start again', async (t) => {
  const config = await boot();
  fails(t, Timer.prototype, 'run', () => true, async () => { throw new TypeError('a defect'); });
  await start(config);
  await waitFor(() => config.logger.lines.length === 3); // the next pause takes 2 seconds
  const begun = performance.now();
  await server.stop();
  assert.ok(performance.now() - begun < 1500, `${performance.now() - begun} ms`);
  assert.deepEqual(server.abandoned, []);
});

test('a part that has worked for ten seconds has a short pause again', async (t) => {
  const config = await boot();
  const now = performance.now.bind(performance);
  let ahead = 0;
  t.mock.method(performance, 'now', () => now() + ahead);
  fails(t, Timer.prototype, 'run', (call) => call <= 3, async () => {
    ahead += 10_000;
    throw new TypeError('a defect');
  });
  await start(config);
  await waitFor(() => config.logger.lines.length === 3);
  assert.deepEqual(firstLines(config), Array(3).fill('error SolidJobs scheduler has ended by itself, it starts again in 100 ms: TypeError: a defect'));
});

test('a part that fails while the server stops is not replaced', async (t) => {
  const config = await boot();
  t.mock.method(Timer.prototype, 'run', async (stopped) => {
    while (!stopped()) await sleep(10);
    throw new TypeError('a defect');
  });
  await start(config);
  await Marked.enqueue(file, 'job', 'halt', 700);
  await waitFor(() => marks().length === 1);
  assert.deepEqual((await server.stop()).map(({ status }) => status), ['crashed']);
  assert.deepEqual(firstLines(config).sort(),
    ['error SolidJobs scheduler crashed: TypeError: a defect', 'error SolidJobs worker 0 crashed: ExecutionHalt: a defect']);
  assert.deepEqual([degraded(config), server.stats().restarts, marks().length], [[], 0, 1]);
});

test('nothing is announced when a server is told to stop', async () => {
  const config = await boot();
  await start(config);
  await Marked.enqueue(file, 'job', 'fail');
  await waitFor(() => marks().length === 2);
  await server.quiet();
  await server.stop();
  assert.deepEqual([config.logger.lines, degraded(config), server.stats().restarts], [[], [], 0]);
});

test('the command ends when the application itself stops the server', async () => {
  await boot();
  const child = spawn(BIN, ['-r', path.join(SUPPORT, 'stops_at_startup.js'), '-c', '1'],
    { env: { ...process.env, REDIS_URL, SOLID_JOBS_LOG_LEVEL: 'info' }, stdio: ['ignore', 'pipe', 'pipe'] });
  let output = '';
  for (const stream of [child.stdout, child.stderr]) stream.on('data', (chunk) => { output += chunk; });
  const status = await Promise.race([new Promise((resolve) => child.once('close', resolve)), sleep(15_000).then(() => 'STILL THERE')]);
  child.kill('SIGKILL');
  assert.equal(status, 0, output);
  assert.doesNotMatch(output, /ERROR|started/);
});

// What another program has written, or what a task has done to its own job.
const UNREADABLE = [{ max_failures: 'many' }, { max_failures: { toString: 1 } }, { retry_within: 'soon' }, { max_failures: 7 },
  { retry_within: 60, first_failed_ms: 'yesterday', created_ms: 'yesterday' }];
const raw = (id, options) => JSON.stringify({ id, task: 'Marked', arguments: ['/dev/null', 'odd', 'fail'], channel: 'default', created_ms: 1, ...options })
  .replace('"max_failures":7', '"max_failures":1e999');

test('options that cannot be read only end their own job', async () => {
  const config = await boot();
  register(Marked);
  const redis = await config.connect();
  await redis.call('SADD', keyspace.CHANNELS, 'default');
  for (const [index, options] of UNREADABLE.entries()) await redis.call('LPUSH', keyspace.channel('default'), raw(`odd-${index}`, options));
  await Marked.enqueue(file, 'next');
  const done = (runner) => marks().length === 1 && runner.job === null;
  assert.deepEqual(await runEngine(config, done), { processed: 1, failed: UNREADABLE.length });
  const discarded = (await redis.call('ZRANGE', keyspace.DISCARDED, 0, -1)).map((member) => JSON.parse(member));
  assert.deepEqual(discarded.map((job) => [job.id, job.failure_count]).sort(), UNREADABLE.map((_, index) => [`odd-${index}`, 1]));
  assert.deepEqual(config.logger.lines,
    UNREADABLE.map((_, index) => `warn SolidJobs cannot read the retry options of job odd-${index}, it is not retried`));
});

test('options that cannot be read only end their own job in SolidEngine', async () => {
  engine = await FakeEngine.open();
  const config = await boot({ backends: { solid_engine: { url: engine.url } } });
  register(Marked);
  for (const [index, options] of UNREADABLE.entries()) engine.add(raw(`odd-${index}`, options));
  engine.add(raw('next', { arguments: [file, 'next'] }));
  const worker = new Backends.Worker(config, { backendName: 'solid_engine', channels: [['default', 1]] });
  const commands = [];
  const running = worker.run({ drain: () => commands.splice(0) });
  running.catch(() => {});
  try {
    await waitFor(() => engine.jobs.at(-1).state === 'completed', { timeout: 5000 });
  } finally {
    commands.push('stop');
  }
  await running;
  assert.equal(worker.job, null);
  assert.deepEqual(engine.jobs.map(({ state }) => state), [...UNREADABLE.map(() => 'dead'), 'completed']);
  assert.equal(config.logger.lines.filter((line) => line.includes('cannot read the retry options')).length, UNREADABLE.length);
});

test('a worker that ends during a job with an odd id does not end the server', async () => {
  engine = await FakeEngine.open();
  const config = settings.useConfig(new Blueprint({ redisUrl: 'redis://127.0.0.1:1/0', concurrency: 1 }));
  Object.assign(config, { backend: 'solid_engine', url: engine.url, requires: [JOBS_FILE], logger: recorder(), rubyCommand: ['/nonexistent'] });
  await start(config);
  engine.add(raw({ toString: 1 }, { arguments: [file, 'odd', 'exit'] }));
  await waitFor(() => config.logger.lines.length === 1);
  assert.match(firstLines(config)[0], / while it was handling job \{"toString":1\} \(Marked\), it starts again in 100 ms: /);
  engine.add(raw('next', { arguments: [file, 'next'] }));
  await waitFor(() => marks().includes('next'));
});

test('a number of failures that cannot be read counts as zero', async () => {
  const config = await boot();
  register(Marked);
  const redis = await config.connect();
  await redis.call('SADD', keyspace.CHANNELS, 'default');
  await redis.call('LPUSH', keyspace.channel('default'), raw('odd', { failure_count: 'x', max_failures: 1 }));
  await runEngine(config, async () => Number(await redis.call('ZCARD', keyspace.RETRIES)) === 1);
  const [member] = await redis.call('ZRANGE', keyspace.RETRIES, 0, 0);
  assert.equal(JSON.parse(member).failure_count, 1);
});

test('a planned job whose channel cannot be read does not hold the others', async () => {
  const config = await boot();
  const redis = await config.connect();
  await redis.call('ZADD', keyspace.PLANNED, 1, raw('odd', { channel: { toString: 1 } }));
  await redis.call('ZADD', keyspace.PLANNED, 2, raw('next', {}));
  await new Timer(config).enqueueDue();
  const [member] = await redis.call('LRANGE', keyspace.channel('default'), 0, -1);
  assert.equal(JSON.parse(member).id, 'next');
  assert.deepEqual([await redis.call('ZCARD', keyspace.PLANNED), await redis.call('HLEN', keyspace.QUARANTINE_RAW)].map(Number), [0, 1]);
});

const bare = Object.create(null);
const unreadable = Object.defineProperty(new RangeError(), 'message', { get() { throw new Error('no message'); } });
const strange = { constructor: { name: 1n } };
const CHANGES = {
  'a BigInt': (box) => { box.value = 10n; },
  'a circle': (box) => { box.value = box; },
  'a value that cannot become JSON': (box) => { box.value = { toJSON() { throw new Error('no JSON'); } }; },
  'half of an emoji': (box) => { box.value = '\u{1F600}'.slice(0, 1); },
};

class Odd extends Task {
  static maxFailures = 3;

  async executeTask(what, box) {
    CHANGES[what]?.(box);
    throw { 'a bare object': bare, 'an error without a readable message': unreadable, 'a strange class': strange }[what] ?? new Error('boom');
  }
}

test('a job that JSON refuses after its run is stored as it was published', async () => {
  for (const what of Object.keys(CHANGES)) {
    const config = await boot();
    register(Odd);
    register(Marked);
    fs.writeFileSync(file, '');
    const redis = await config.connect();
    await Odd.enqueue(what, { value: 1 });
    const { _solid_jobs_publication: barrier, ...published } = JSON.parse(await redis.call('LINDEX', keyspace.channel('default'), 0));
    assert.ok(barrier);
    await Marked.enqueue(file, 'next');
    await runEngine(config, async () => marks().length === 1 && Number(await redis.call('ZCARD', keyspace.RETRIES)) === 1);
    const stored = JSON.parse((await redis.call('ZRANGE', keyspace.RETRIES, 0, 0))[0]);
    const { exception_message: message, exception_type: type, failure_count: count, first_failed_ms: first, last_failed_ms: last, ...rest } = stored;
    assert.deepEqual(rest, published, what);
    assert.deepEqual([message, type, count, first === last && first > 0], ['boom', 'Error', 1, true], what);
  }
});

test('an error that cannot be read ends its job, not the worker', async () => {
  for (const [what, type, message] of [
    ['a bare object', 'Error', '(its message cannot be read)'],
    ['an error without a readable message', 'RangeError', '(its message cannot be read)'],
    ['a strange class', '1', '[object Object]'],
  ]) {
    const config = await boot();
    register(Odd);
    const redis = await config.connect();
    await Odd.enqueue(what, {});
    await runEngine(config, async () => Number(await redis.call('ZCARD', keyspace.RETRIES)) === 1);
    const stored = JSON.parse((await redis.call('ZRANGE', keyspace.RETRIES, 0, 0))[0]);
    assert.deepEqual([stored.exception_type, stored.exception_message], [type, message], what);
    const [, event] = config.instrumenter.events.find(([name]) => name === 'job.failed');
    assert.deepEqual([event.error_class, event.error_message], [type, message], what);
  }
});

test('an instrumenter can fail with anything', async () => {
  const config = await boot();
  for (const instrument of [() => { throw undefined; }, () => Promise.reject(undefined), () => { throw bare; }]) { // eslint-disable-line no-throw-literal
    config.instrumenter = { instrument };
    emit(config, 'started', { id: '1' });
    await sleep(5);
  }
  assert.deepEqual(config.logger.lines, ['undefined', 'undefined', '(its message cannot be read)'].map((text) => `warn SolidJobs telemetry failed: Error: ${text}`));
});
