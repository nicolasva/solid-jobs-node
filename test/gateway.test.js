'use strict';

// The protocol between Node.js and the Ruby sidecar.
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const net = require('node:net');
const os = require('node:os');
const path = require('node:path');
const { execFileSync } = require('node:child_process');
const { setup, teardown, waitFor, REDIS_URL } = require('./helpers');
const { LossyRedis } = require('./support/lossy_redis');
const { GatewayPool } = require('../lib/ipc');
const { RedisCommandError, RedisConnectionError, RedisProtocolError } = require('../lib/errors');

test.afterEach(teardown);

// Speaks to the sidecar without the client of this package. Resolves to the lines it answers until it closes, or until
// `count` lines have come.
function raw(socketPath, chunks, count) {
  return new Promise((resolve, reject) => {
    const socket = net.connect({ path: socketPath });
    let connected = false;
    let received = '';
    const lines = () => received.split('\n').filter(Boolean).map((line) => JSON.parse(line));
    socket.setEncoding('utf8');
    socket.on('data', (chunk) => {
      received += chunk;
      if (lines().length >= count) socket.destroy();
    });
    socket.on('connect', () => { connected = true; });
    socket.on('error', (error) => (connected ? undefined : reject(error))); // it can close before it has read everything
    socket.on('close', () => resolve(lines()));
    for (const chunk of chunks) socket.write(chunk);
  });
}

test('a request that is too long ends its connection', async () => {
  const config = await setup();
  await config.connect();
  const long = `${JSON.stringify({ command: 'ECHO', args: ['x'.repeat(65 * 1024 * 1024)] })}\n`;
  const ping = `${JSON.stringify({ command: 'PING' })}\n`;
  const replies = await raw(config.gatewaySocket, [long, ping, ping], 3);
  // None when the end of the connection is seen before the error is read.
  assert.ok(replies.length <= 1, `${replies.length} replies: ${JSON.stringify(replies).slice(0, 200)}`);
  assert.ok(replies.every(({ status }) => status === 'ERROR'));
});

test('a request that is too long is refused before it leaves, and the others are served', async () => {
  const config = await setup();
  const redis = await config.connect();
  await redis.call('SET', 'k', 'v');
  const [refused, served] = await Promise.allSettled([redis.call('SET', 'big', 'x'.repeat(65 * 1024 * 1024)), redis.call('GET', 'k')]);
  assert.ok(refused.reason instanceof RedisCommandError);
  assert.equal(served.value, 'v');
});

test('a message of the sidecar does not quote the request', async () => {
  const config = await setup();
  const [reply] = await raw(config.gatewaySocket, ['{"command":"SET","args":["k","secret-of-a-customer"\n'], 1);
  assert.equal(reply.status, 'ERROR');
  assert.doesNotMatch(JSON.stringify(reply), /secret/);
});

test('bytes that are not text keep their value in both directions', async () => {
  const config = await setup();
  const redis = await config.connect();
  const bytes = Buffer.from([0x22, 0xff, 0x00, 0xc3, 0xa9, 0xfe]);
  await redis.call('SET', 'clé', bytes);
  assert.deepEqual(await redis.execute(['GET', 'clé'], { exact: true }), bytes);
  assert.equal(await redis.call('GET', 'clé'), bytes.toString());
  assert.equal(Number(await redis.call('STRLEN', 'clé')), 6);
  await redis.call('SET', 'text', 'é');
  assert.equal(await redis.execute(['GET', 'text'], { exact: true }), 'é');
});

test('only a command that may run twice is sent again after a lost reply', async () => {
  const relay = await LossyRedis.open(REDIS_URL);
  try {
    const config = await setup({ redisUrl: relay.url });
    const redis = await config.connect();
    relay.loseReply('counter');
    await assert.rejects(redis.call('INCR', 'counter'), (error) => error instanceof RedisConnectionError && error.outcomeUnknown);
    assert.equal(await redis.call('GET', 'counter'), '1');
    relay.loseReply('member');
    assert.equal(await redis.idempotentCall('ZADD', 'set', 1, 'member'), 0, 'the first one had been applied');
    relay.loseReply('mixed');
    await assert.rejects(redis.pipelined((pipeline) => {
      pipeline.idempotentCall('SET', 'mixed', 1);
      pipeline.call('INCR', 'mixed');
    }), (error) => error.outcomeUnknown);
    relay.loseReply('safe');
    assert.deepEqual(await redis.pipelined((pipeline) => {
      pipeline.idempotentCall('SET', 'safe', 1);
      pipeline.idempotentCall('SADD', 'safe-set', 1);
    }), ['OK', 0]);
  } finally {
    await teardown();
    relay.close();
  }
});

// A sidecar that answers what it is told to.
async function fakeSidecar(answer) {
  const directory = fs.mkdtempSync(path.join(os.tmpdir(), 'sj-fake-'));
  const server = net.createServer((socket) => {
    socket.on('error', () => {});
    socket.on('data', (data) => answer(socket, data.toString()));
  });
  const socketPath = path.join(directory, 's.sock');
  await new Promise((resolve) => server.listen(socketPath, resolve));
  const pool = new GatewayPool(socketPath, { timeoutMs: 300 });
  return { pool, close: () => { pool.close(); server.close(); fs.rmSync(directory, { recursive: true, force: true }); } };
}

test('a reply that cannot be read, or that nobody has asked for, ends the connection', async () => {
  let answers = ['not json\n{"status":"OK","data":"late"}\n', '{"status":"OK","data":1}\n{"status":"OK","data":"unasked"}\n', '{"status":"OK","data":2}\n'];
  const { pool, close } = await fakeSidecar((socket) => socket.write(answers.shift()));
  try {
    const failed = await Promise.allSettled([pool.call('GET', 'a')]);
    assert.ok(failed[0].reason instanceof RedisConnectionError && failed[0].reason.outcomeUnknown);
    assert.equal(await pool.call('GET', 'b'), 1);
    await new Promise((resolve) => setTimeout(resolve, 30));
    assert.equal(await pool.call('GET', 'c'), 2);
  } finally {
    close();
  }
});

test('a connection is not used again after a timeout', async () => {
  let calls = 0;
  const { pool, close } = await fakeSidecar((socket) => {
    calls += 1;
    if (calls === 1) setTimeout(() => socket.destroyed || socket.write('{"status":"OK","data":"late"}\n'), 400);
    else socket.write('{"status":"OK","data":"mine"}\n');
  });
  try {
    await assert.rejects(pool.call('GET', 'a'), (error) => error instanceof RedisConnectionError && error.outcomeUnknown);
    assert.equal(await pool.call('GET', 'b'), 'mine');
  } finally {
    close();
  }
});

test('a publication is only confirmed by replies that fit its commands', async () => {
  const { Publisher, Blueprint } = require('../lib');
  for (const data of [['OK', 1, 1], [1, 'OK'], [1, 'OK', 0], 'OK', null]) {
    const { pool, close } = await fakeSidecar((socket) => socket.write(`${JSON.stringify({ status: 'OK', data })}\n`));
    try {
      const config = Object.assign(new Blueprint({ redisUrl: REDIS_URL }), { pool });
      await assert.rejects(new Publisher(config).publish({ task: 'X', arguments: [] }),
        (error) => error instanceof RedisProtocolError && error.outcomeUnknown, JSON.stringify(data));
    } finally {
      close();
    }
  }
});

// The process of the sidecar behind this socket.
function sidecarOf(socketPath) {
  const line = execFileSync('ps', ['-axo', 'pid=,command=']).toString().split('\n')
    .find((candidate) => candidate.includes('solid_redis_gateway') && candidate.includes(socketPath));
  return line && Number(line.trim().split(/\s+/)[0]);
}

test('a process that only publishes starts its sidecar again when it has died', async () => {
  const config = await setup({ concurrency: 1 });
  const redis = await config.connect();
  process.kill(sidecarOf(config.gatewaySocket), 'SIGKILL');
  await waitFor(() => !sidecarOf(config.gatewaySocket));
  const answered = await waitFor(() => redis.call('SET', 'k', 'v').catch(() => null), { timeout: 5000 });
  assert.equal(answered, 'OK');
});

test('a sidecar that could not be started again is tried again on the same socket', async () => {
  const gateway = require('../lib/gateway');
  const directory = fs.mkdtempSync(path.join(os.tmpdir(), 'sj-ruby-'));
  const switched = path.join(directory, 'ruby');
  const ruby = (process.env.SOLID_JOBS_RUBY || 'ruby').split(/\s+/)[0];
  const install = (body) => fs.writeFileSync(switched, `#!/bin/sh\n${body}\n`, { mode: 0o755 });
  install(`exec ${ruby} "$@"`);
  try {
    const socketPath = await gateway.ensure(REDIS_URL, [switched]);
    install('echo "no Ruby for now" >&2; exit 1');
    process.kill(sidecarOf(socketPath), 'SIGKILL');
    await waitFor(() => gateway.revive().then(() => false, (error) => /no Ruby for now/.test(error.message)));
    install(`exec ${ruby} "$@"`);
    assert.equal(await gateway.revive(), 1);
    const pool = new GatewayPool(socketPath);
    assert.equal(await pool.call('SET', 'k', 'v'), 'OK');
    pool.close();
  } finally {
    fs.rmSync(directory, { recursive: true, force: true });
  }
});
