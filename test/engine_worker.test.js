'use strict';

// The worker of a SolidEngine channel: nothing that the engine or the network answers ends it.
const test = require('node:test');
const assert = require('node:assert/strict');
const { observer, recorder, waitFor } = require('./helpers');
const { FakeEngine, frame } = require('./support/fake_engine');
const { Backends, Blueprint, SolidEngine, SolidEngineConnectionError, SolidEngineError, Task } = require('../lib');
const { register } = require('../lib/task');

let engine;
let config;
const state = { runs: [], final: [], outcome: null, delay: null, wait: null };

class Probe extends Task {
  static maxFailures = 2;

  static async retryDelay() {
    if (state.delay instanceof Error) throw state.delay;
    return state.delay;
  }

  static async afterFinalFailure(envelope, error) {
    state.final.push([envelope.id, error.message]);
    if (state.finalError) throw state.finalError;
  }

  async executeTask(value) {
    state.runs.push(value);
    await state.wait?.();
    if (state.outcome) throw state.outcome;
    return value;
  }
}

test.beforeEach(async () => {
  Object.assign(state, { runs: [], final: [], outcome: null, delay: null, wait: null, finalError: null });
  register(Probe);
  engine = await FakeEngine.open();
  config = new Blueprint();
  Object.assign(config, { backend: 'solid_engine', logger: recorder(), instrumenter: observer(), retryBaseDelay: 8 });
  config.backends = { solid_engine: { url: engine.url, leaseMs: 300, timeout: 200 } };
});

test.afterEach(() => {
  config.close();
  engine.close();
});

const envelope = (extra = {}) => JSON.stringify({ id: '00000000-0000-4000-8000-000000000001', task: 'Probe', arguments: ['v'], channel: 'default', max_failures: 2, ...extra });

async function run(done, { channels = [['default', 1]] } = {}) {
  const worker = new Backends.Worker(config, { backendName: 'solid_engine', channels });
  const commands = [];
  const running = worker.run({ drain: () => commands.splice(0) });
  let failure = null;
  running.catch((error) => { failure = error; });
  try {
    await waitFor(() => {
      if (failure) throw failure;
      return done();
    }, { timeout: 5000, interval: 5 });
  } finally {
    commands.push('stop');
  }
  return running;
}

const states = () => engine.jobs.map((job) => job.state);
const lifecycle = () => config.instrumenter.names().map((name) => name.slice(4));

test('a job is executed and acknowledged', async () => {
  engine.add(envelope());
  assert.deepEqual(await run(() => states()[0] === 'completed'), { processed: 1, failed: 0 });
  assert.deepEqual(state.runs, ['v']);
  assert.deepEqual(lifecycle(), ['reserved', 'started', 'completed', 'acknowledged']);
  const [, payload] = config.instrumenter.events[0];
  assert.deepEqual([payload.job_class, payload.queue, payload.attempt, payload.reservation_id, payload.worker_id], ['Probe', 'default', 1, '1', 0]);
});

for (const code of ['overloaded', 'shutting_down', 'internal', 'close']) {
  test(`${code}: a failed reservation is tried again`, async () => {
    engine.add(envelope());
    const rule = engine.answer('claim', code, { times: 3 });
    await run(() => states()[0] === 'completed');
    assert.equal(rule.hits, 3);
    assert.deepEqual(state.runs, ['v']);
    assert.equal(config.logger.lines.length, 1);
  });

  test(`${code}: an acknowledgement without confirmation leaves the job to its lease`, async () => {
    const job = engine.add(envelope());
    engine.answer('ack', code);
    const result = await run(() => {
      if (engine.count('ack') === 1 && job.attempts === 1) job.state = 'ready'; // the lease expires
      return job.state === 'completed';
    });
    assert.deepEqual(result, { processed: 1, failed: 0 });
    assert.deepEqual(state.runs, ['v', 'v']);
    assert.equal(lifecycle().filter((name) => name === 'acknowledged').length, 1);
  });
}

test('the acknowledgement of a job that another worker has is refused, and not announced', async () => {
  const job = engine.add(envelope());
  state.wait = () => { job.reservation += 1n; };
  assert.deepEqual(await run(() => engine.count('ack') === 1), { processed: 0, failed: 0 });
  assert.deepEqual(lifecycle(), ['reserved', 'started', 'completed']);
  assert.match(config.logger.lines.join('\n'), /Claim fencing rejected stale settlement/);
});

test('a failed job is tried again after the usual delay, then kept as dead', async () => {
  const job = engine.add(envelope());
  state.outcome = new Error('boom');
  assert.deepEqual(await run(() => job.state === 'dead'), { processed: 0, failed: 3 });
  assert.equal(state.runs.length, 3);
  const delays = job.delays.map(Number);
  assert.ok(delays[0] >= 4000 && delays[0] <= 8000 && delays[1] >= 8000 && delays[1] <= 16000, String(delays));
  assert.deepEqual(state.final, [[job && JSON.parse(job.payload).id, 'boom']]);
  assert.deepEqual(lifecycle().filter((name) => ['retry_scheduled', 'dead'].includes(name)), ['retry_scheduled', 'retry_scheduled', 'dead']);
});

test('the task chooses the delay, or ends the job', async () => {
  state.outcome = new Error('boom');
  for (const [delay, stored] of [[1.5, [1500n]], [-3, [0n]], [1e300, [BigInt(Number.MAX_SAFE_INTEGER)]], ['drop', []], ['archive', []]]) {
    state.delay = delay;
    engine.jobs.length = 0;
    const job = engine.add(envelope({ max_failures: 1 }));
    await run(() => job.state === 'dead');
    assert.deepEqual(job.delays, stored, String(delay));
  }
  assert.equal(state.final.length, 3, 'drop and archive do not call afterFinalFailure');
});

test('retry_within starts when the job is created', async () => {
  state.outcome = new Error('boom');
  const job = engine.add(envelope({ retry_within: 60, created_ms: Date.now() - 55_000, max_failures: 0 }));
  await run(() => job.attempts >= 5);
  assert.notEqual(job.state, 'dead');
  job.state = 'completed';
  const old = engine.add(envelope({ retry_within: 60, created_ms: Date.now() - 61_000 }), { id: '00000000-0000-4000-8000-000000000002' });
  await run(() => old.state === 'dead');
  assert.equal(old.attempts, 1);
});

for (const [name, change] of Object.entries({
  'a delay that is not a number': { delay: NaN }, 'a retryDelay that fails': { delay: new Error('callback') },
  'an afterFinalFailure that fails': { finalError: new Error('callback') },
})) {
  test(`${name} does not end the worker`, async () => {
    Object.assign(state, change, { outcome: new Error('boom') });
    const job = engine.add(envelope({ max_failures: 1 }));
    await run(() => job.state === 'dead');
    assert.equal(state.runs.length, 2);
    assert.ok(config.logger.lines.length > 0);
  });
}

test('a payload that is not a job is kept as dead, and the next job runs', async () => {
  const foreign = engine.add(Buffer.from([0xff, 0x00]), { id: '00000000-0000-4000-8000-0000000000aa' });
  const list = engine.add('[1]', { id: '00000000-0000-4000-8000-0000000000ab' });
  const job = engine.add(envelope());
  await run(() => job.state === 'completed');
  assert.deepEqual([foreign.state, list.state], ['dead', 'dead']);
  assert.match(config.logger.lines[0], /cannot run job 00000000-0000-4000-8000-0000000000aa/);
});

test('channels are visited as often as their weight says', async () => {
  const seen = [];
  const claim = engine.claim.bind(engine);
  engine.claim = (body) => { seen.push(body.readUInt16LE(0)); return claim(body); };
  await run(() => seen.length >= 40, { channels: [['a', 3], ['b', 1]] });
  const { SolidEngine: Client } = Backends;
  const a = new Client({ url: engine.url }).channelId('a');
  assert.equal(seen.slice(0, 40).filter((id) => id === a).length, 30);
});

test('the lease of a running job is extended, also after a cut of the network', async () => {
  const job = engine.add(envelope());
  engine.answer('extend', 'close');
  state.wait = () => waitFor(() => job.extended >= 2, { timeout: 3000, interval: 5 });
  await run(() => job.state === 'completed');
  assert.deepEqual(state.runs, ['v']);
  assert.equal(engine.count('extend'), 3);
});

test('a lease that the engine refuses to extend is given up, and reported', async () => {
  const job = engine.add(envelope());
  state.wait = async () => {
    job.reservation += 1n;
    await waitFor(() => config.logger.lines.length > 0, { timeout: 3000, interval: 5 });
  };
  await run(() => engine.count('ack') === 1);
  assert.match(config.logger.lines[0], /lost the lease of job/);
  assert.equal(engine.count('extend'), 1);
});

test('a job reserved during a stop is run, not given back', async () => {
  engine.add(envelope());
  const worker = new Backends.Worker(config, { backendName: 'solid_engine', channels: [['default', 1]] });
  const commands = [];
  state.wait = () => { commands.push('stop'); };
  engine.add(envelope(), { id: '00000000-0000-4000-8000-000000000002' });
  assert.deepEqual(await worker.run({ drain: () => commands.splice(0) }), { processed: 1, failed: 0 });
  assert.deepEqual(states(), ['completed', 'ready']);
  assert.equal(engine.count('nack'), 0);
});

test('a client never gives a request the reply of another one', async () => {
  const client = new SolidEngine({ url: engine.url, timeout: 1000 });
  const body = Buffer.concat([Buffer.alloc(16), Buffer.from([0])]);
  const wrong = {
    'another request': (type, id) => frame(type | 0x80, id + 1n, body),
    'another type': (type, id) => frame(0x84, id, body),
    'a bad checksum': (type, id) => { const data = frame(type | 0x80, id, body); data[data.length - 1] ^= 1; return data; },
    'two replies': (type, id) => Buffer.concat([frame(type | 0x80, id, body), frame(type | 0x80, id + 1n, body)]),
    'no frame': () => Buffer.from('HTTP/1.1 400 Bad Request\r\n\r\n'),
    nothing: () => Buffer.alloc(0),
  };
  for (const [name, answer] of Object.entries(wrong)) {
    engine.answer('push', answer);
    const pushed = await client.enqueue({ task: 'Probe', arguments: [] }).then(() => null, (error) => error);
    if (name === 'two replies') assert.equal(pushed, null);
    else assert.ok(pushed instanceof SolidEngineConnectionError && pushed.outcomeUnknown, name);
    const before = engine.jobs.length;
    assert.equal((await client.enqueue({ task: 'Probe', arguments: [name] })).duplicate, false, name);
    assert.equal(engine.jobs.length, before + 1, name);
  }
  engine.answer('ping', 'close');
  assert.equal(await client.ping(), true, 'a read is repeated');
  engine.answer('push', 'overloaded');
  await assert.rejects(client.enqueue({ task: 'Probe', arguments: [] }), (error) => error instanceof SolidEngineError && error.code === 'overloaded' && !error.outcomeUnknown);
  client.close();
});
