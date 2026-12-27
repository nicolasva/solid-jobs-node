'use strict';

// Conformance tests against a real solid-engine-server (set SOLID_ENGINE_BIN).
const test = require('node:test');
const assert = require('node:assert');
const fs = require('node:fs');
const os = require('node:os');
const path = require('node:path');
const crypto = require('node:crypto');
const { spawn } = require('node:child_process');
const { SolidEngine, SolidEngineError } = require('../lib/backends/solid_engine');
const { Blueprint } = require('../lib/blueprint');
const { untilItListens } = require('./support/solid_engine');

const BIN = process.env.SOLID_ENGINE_BIN;
const envelope = (extra = {}) => ({ task: 'Demo', arguments: [1], channel: 'default', ...extra });

async function withEngine(fn) {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'solid-engine-test-'));
  const sock = path.join(dir, 'engine.sock');
  const cfg = path.join(dir, 'engine.toml');
  fs.writeFileSync(cfg, `[server]\nunix_socket = "${sock}"\ntcp_addr = "127.0.0.1:0"\n`);
  const proc = spawn(BIN, ['--config', cfg], { stdio: 'ignore' });
  const backend = new SolidEngine({ url: `unix://${sock}` });
  try {
    await untilItListens(sock, proc);
    await fn(backend, sock);
  } finally {
    backend.close();
    proc.kill('SIGTERM');
    fs.rmSync(dir, { recursive: true, force: true });
  }
}

const opts = { skip: !BIN && 'SOLID_ENGINE_BIN not set' };

test('enqueue, claim and ack', opts, () => withEngine(async (b) => {
  const result = await b.enqueue(envelope());
  assert.equal(result.duplicate, false);
  const lease = await b.claim();
  assert.equal(lease.envelope.id, result.id);
  assert.ok(await b.ack(lease));
  assert.equal((await b.job(result.id)).state, 'completed');
  assert.equal(await b.claim(), null);
}));

test('idempotent enqueue', opts, () => withEngine(async (b) => {
  const id = crypto.randomUUID();
  await b.enqueue(envelope({ id }));
  assert.equal((await b.enqueue(envelope({ id }))).duplicate, true);
}));

test('nack retries and stale ack is rejected', opts, () => withEngine(async (b) => {
  await b.enqueue(envelope());
  const first = await b.claim();
  await b.nack(first, { delay: 0 });
  await assert.rejects(b.ack(first), (e) => e instanceof SolidEngineError && e.code === 'stale_reservation');
  const second = await b.claim();
  assert.equal(second.attempts, 2);
  assert.ok(second.fencingToken > first.fencingToken);
}));

test('schedule, extend, cancel and stats', opts, () => withEngine(async (b) => {
  const scheduled = await b.schedule(envelope(), Date.now() / 1000 + 60);
  assert.equal(await b.claim(), null);
  assert.equal((await b.job(scheduled.id)).state, 'scheduled');
  await b.cancel(scheduled.id);
  assert.equal((await b.job(scheduled.id)).state, 'cancelled');
  await b.enqueue(envelope());
  const lease = await b.claim({ leaseMs: 1000 });
  const before = lease.leaseDeadline;
  assert.ok((await b.extendLease(lease, 60_000)) > before);
  const stats = await b.stats();
  assert.equal(stats.claimed, 1);
  assert.equal(stats.pushed, 2);
}));

test('blueprint selects the backend', opts, () => withEngine(async (_b, sock) => {
  const config = new Blueprint({ redisUrl: 'redis://127.0.0.1:1/0' });
  assert.equal(config.engineBackend, null);
  config.backend = 'solid_engine';
  config.url = `unix://${sock}`;
  assert.ok(await config.engineBackend.ping());
  config.close();
}));
