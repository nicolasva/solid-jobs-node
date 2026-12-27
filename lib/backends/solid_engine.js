'use strict';

// Native client and backend adapter for the SolidEngine storage engine
// (binary protocol v1 over Unix sockets or TCP).
//
//   config.backend = 'solid_engine';
//   config.url = 'unix:///var/run/solidengine.sock';

const net = require('node:net');
const zlib = require('node:zlib');
const crypto = require('node:crypto');
const { Base } = require('./base');
const { ConfigurationError, SolidJobsError } = require('../errors');
const { encode } = require('../json_text');

const MAGIC = 0x474e4553;
const VERSION = 1;
const HEADER_LEN = 20;
const RESPONSE_BIT = 0x80;
const ERROR = 0xff;
const DELAY_FROM_POLICY = 0xffffffffffffffffn;
const MASK64 = 0xffffffffffffffffn;

const T = { PING: 1, PUSH_JOB: 2, CLAIM_NEXT_JOB: 3, ACK_JOB: 4, NACK_JOB: 5, EXTEND_LEASE: 6, GET_JOB: 7, CANCEL_JOB: 8, GET_QUEUE_STATS: 10 };
const READS = new Set([T.PING, T.GET_JOB, T.GET_QUEUE_STATS]);
const ERROR_CODES = { 1: 'bad_request', 2: 'not_found', 3: 'stale_reservation', 4: 'invalid_state', 5: 'overloaded', 6: 'payload_too_large', 7: 'internal', 8: 'shutting_down' };
const JOB_STATES = ['ready', 'claimed', 'completed', 'scheduled', 'dead', 'cancelled'];
const STATS_FIELDS = ['ready', 'claimed', 'scheduled', 'completed', 'dead', 'cancelled', 'pushed', 'claims', 'acks', 'nacks', 'lease_expirations'];
const CAPABILITIES = Object.freeze(['scheduling', 'fencing_tokens', 'lease_extension', 'get_job', 'cancel',
  'deduplication', 'crash_recovery', 'server_side_retries']);

// The engine has answered with an error; `code` is one of ERROR_CODES.
class SolidEngineError extends SolidJobsError {
  constructor(code, message, options) {
    super(`${code}: ${message}`, options);
    this.code = code;
    this.outcomeUnknown = false;
  }
}

// No complete reply came. `outcomeUnknown` is true when the engine may have done what was asked.
class SolidEngineConnectionError extends SolidEngineError {
  constructor(message, { outcomeUnknown = false, ...options } = {}) {
    super('connection_lost', message, options);
    this.outcomeUnknown = outcomeUnknown;
  }
}

// zlib.crc32 came with Node 20.15 and 22.2.
const CRC_TABLE = Array.from({ length: 256 }, (_, index) => {
  let value = index;
  for (let bit = 0; bit < 8; bit += 1) value = value & 1 ? 0xedb88320 ^ (value >>> 1) : value >>> 1;
  return value >>> 0;
});

function crc32Table(buffer, previous = 0) {
  let crc = ~previous;
  for (const byte of buffer) crc = CRC_TABLE[(crc ^ byte) & 0xff] ^ (crc >>> 8);
  return ~crc >>> 0;
}

const crc32Of = zlib.crc32 || crc32Table;

function crc32(...buffers) {
  let crc = 0;
  for (const buffer of buffers) crc = crc32Of(buffer, crc);
  return crc >>> 0;
}

// A delay in seconds as the engine wants it: never negative, which the engine would take for centuries.
function milliseconds(seconds) {
  if (Number.isNaN(Number(seconds))) throw new TypeError(`invalid delay: ${seconds}`);
  return Math.min(Math.max(0, Math.ceil(seconds * 1000)), Number.MAX_SAFE_INTEGER);
}

function u128(value) {
  const buf = Buffer.alloc(16);
  buf.writeBigUInt64LE(value & MASK64, 0);
  buf.writeBigUInt64LE(value >> 64n, 8);
  return buf;
}

function readU128(buf, offset) {
  return buf.readBigUInt64LE(offset) | (buf.readBigUInt64LE(offset + 8) << 64n);
}

function bytes(data) {
  const head = Buffer.alloc(4);
  head.writeUInt32LE(data.length);
  return Buffer.concat([head, data]);
}

function uuidToInt(id) {
  const hex = String(id).replace(/-/g, '');
  if (!/^[0-9a-f]{32}$/i.test(hex)) throw new TypeError(`job id must be a UUID: ${id}`);
  return BigInt(`0x${hex}`);
}

function intToUuid(value) {
  const hex = value.toString(16).padStart(32, '0');
  return `${hex.slice(0, 8)}-${hex.slice(8, 12)}-${hex.slice(12, 16)}-${hex.slice(16, 20)}-${hex.slice(20)}`;
}

// The payload belongs to whoever has pushed the job: null if it is not one of ours.
function readEnvelope(payload) {
  try {
    const envelope = JSON.parse(payload.toString());
    return envelope && typeof envelope === 'object' && !Array.isArray(envelope) ? envelope : null;
  } catch {
    return null;
  }
}

// A reserved job, with the tokens that `ack`, `nack` and `extendLease` need.
class Lease {
  constructor(fields) {
    Object.assign(this, fields);
    this.envelope = readEnvelope(this.payload);
  }

  get id() { return this.envelope?.id ?? intToUuid(this.jobId); }

  get channel() { return this.envelope?.channel; }

  get attempt() { return this.attempts; }
}

// One connection. It ends as soon as a request does not get its complete reply, or something comes that nobody has
// asked for: a later request would read what belongs to an earlier one.
class Link {
  constructor(socket) {
    this.socket = socket;
    this.closed = false;
    this.request = null;
    this.chunks = [];
    this.received = 0;
    socket.on('data', (chunk) => this.onData(chunk));
    socket.on('error', (error) => this.fail(error.message, { cause: error, lost: true }));
    socket.on('close', () => this.fail('connection closed', { lost: true }));
    socket.unref(); // an idle connection does not keep the process alive
  }

  static open(url, timeout) {
    return new Promise((resolve, reject) => {
      const socket = url.protocol === 'unix:'
        ? net.createConnection({ path: decodeURIComponent(url.pathname) })
        : net.createConnection({ host: url.hostname.replace(/^\[|\]$/g, ''), port: Number(url.port), noDelay: true });
      const fail = (message, cause) => {
        clearTimeout(timer);
        socket.destroy();
        reject(new SolidEngineConnectionError(`cannot reach SolidEngine at ${url.href}: ${message}`, { cause }));
      };
      const timer = setTimeout(() => fail('connection timeout'), timeout);
      const onError = (error) => fail(error.message, error);
      socket.once('error', onError);
      socket.once('connect', () => {
        clearTimeout(timer);
        socket.removeListener('error', onError);
        resolve(new Link(socket));
      });
    });
  }

  exchange(id, type, body, timeout) {
    return new Promise((resolve, reject) => {
      const request = { id, type, resolve, reject, sent: false };
      request.timer = setTimeout(() => this.fail('read timeout'), timeout);
      this.request = request;
      const header = Buffer.alloc(HEADER_LEN);
      header.writeUInt32LE(MAGIC, 0);
      header.writeUInt8(VERSION, 4);
      header.writeUInt8(type, 5);
      header.writeBigUInt64LE(id, 8);
      header.writeUInt32LE(body.length, 16);
      const crc = Buffer.alloc(4);
      crc.writeUInt32LE(crc32(header, body));
      this.socket.ref();
      this.socket.write(Buffer.concat([header, body, crc]), (error) => { if (!error) request.sent = true; });
    });
  }

  onData(chunk) {
    if (!this.request) {
      this.fail('unexpected data');
      return;
    }
    this.chunks.push(chunk);
    this.received += chunk.length;
    if (this.received < HEADER_LEN) return;
    if (this.chunks[0].length < HEADER_LEN) this.chunks = [Buffer.concat(this.chunks)];
    const [first] = this.chunks;
    if (first.readUInt32LE(0) !== MAGIC || first[4] !== VERSION) {
      this.fail('bad frame header');
      return;
    }
    const length = first.readUInt32LE(16);
    const size = HEADER_LEN + length + 4;
    if (this.received < size) return;
    const frame = this.chunks.length === 1 ? first : Buffer.concat(this.chunks);
    this.chunks = [];
    this.received = 0;
    this.reply(frame.subarray(0, HEADER_LEN), frame.subarray(HEADER_LEN, size - 4), frame.readUInt32LE(size - 4), frame.length > size);
  }

  reply(header, body, crc, tooMuch) {
    const { id, type } = this.request;
    const replyType = header[5];
    if (crc !== crc32(header, body)) this.fail('checksum mismatch');
    else if (header.readBigUInt64LE(8) !== id) this.fail('unexpected request id');
    else if (replyType !== ERROR && replyType !== (type | RESPONSE_BIT)) this.fail('unexpected response type');
    else {
      const request = this.settle();
      if (tooMuch) this.fail('unexpected data');
      if (replyType === ERROR) {
        const text = body.subarray(6, 6 + body.readUInt32LE(2)).toString();
        request.reject(new SolidEngineError(ERROR_CODES[body.readUInt16LE(0)] || 'internal', text));
      } else request.resolve(body);
    }
  }

  settle() {
    const { request } = this;
    this.request = null;
    clearTimeout(request.timer);
    this.socket.unref();
    return request;
  }

  fail(message, { cause, lost = false } = {}) {
    if (this.closed) return;
    this.closed = true;
    this.socket.destroy();
    if (!this.request) return;
    const request = this.settle();
    const error = new SolidEngineConnectionError(message, { cause, outcomeUnknown: request.sent && !READS.has(request.type) });
    error.lost = lost;
    request.reject(error);
  }
}

class SolidEngine extends Base {
  constructor({ url, channelIds = {}, leaseMs = 30_000, timeout = 5000 } = {}) {
    super();
    if (!url) throw new ConfigurationError('SolidEngine needs a url');
    this.url = new URL(url);
    if (!['unix:', 'tcp:'].includes(this.url.protocol)) throw new ConfigurationError(`unsupported SolidEngine url scheme: ${this.url.protocol}`);
    this.channelIds = channelIds;
    this.leaseMs = leaseMs;
    this.timeout = timeout;
    this.link = null;
    this.requestId = 0n;
    this.chain = Promise.resolve();
  }

  get capabilities() { return CAPABILITIES; }

  ping() { return this.call(T.PING).then(() => true); }

  async enqueue(envelope, { runAt = null, priority = 0, maxAttempts = 0, partitionKey = '' } = {}) {
    const item = { ...envelope };
    item.id = item.id || crypto.randomUUID();
    if (runAt == null && item.run_at != null) runAt = item.run_at;
    delete item.run_at;
    const delayMs = runAt ? milliseconds(runAt - Date.now() / 1000) : 0;
    const fixed = Buffer.alloc(15);
    fixed.writeUInt16LE(this.channelId(item.channel || 'default'), 0);
    fixed.writeUInt8(priority, 2);
    fixed.writeUInt32LE(maxAttempts, 3);
    fixed.writeBigUInt64LE(BigInt(delayMs), 7);
    const body = Buffer.concat([u128(uuidToInt(item.id)), fixed, bytes(Buffer.from(partitionKey)), bytes(Buffer.from(encode(item, envelope)))]);
    const reply = await this.call(T.PUSH_JOB, body);
    return { id: item.id, duplicate: reply[16] !== 0 };
  }

  schedule(envelope, runAt, options = {}) { return this.enqueue(envelope, { ...options, runAt }); }

  // The engine counts the attempts too: a job whose workers all die does not come back for ever.
  async enqueueMany(envelopes) {
    for (const envelope of envelopes) {
      const failures = envelope.max_failures;
      const bounded = failures != null && envelope.retry_within == null;
      await this.enqueue(envelope, { maxAttempts: bounded ? Number(failures) + 1 : 0 });
    }
    return [];
  }

  // claim('bulk', { leaseMs, waitMs }) or claim({ channel: 'bulk', leaseMs, waitMs })
  async claim(channel = 'default', options = {}) {
    if (channel && typeof channel === 'object') return this.claim(channel.channel, channel);
    const { leaseMs = this.leaseMs, waitMs = 0 } = options;
    const body = Buffer.alloc(10);
    body.writeUInt16LE(this.channelId(channel), 0);
    body.writeUInt32LE(leaseMs, 2);
    body.writeUInt32LE(waitMs, 6);
    const reply = await this.call(T.CLAIM_NEXT_JOB, body, waitMs + this.timeout);
    if (reply[0] === 0) return null;
    return new Lease({
      jobId: readU128(reply, 1),
      reservationId: reply.readBigUInt64LE(17),
      fencingToken: reply.readBigUInt64LE(25),
      leaseDeadline: reply.readBigUInt64LE(33),
      attempts: reply.readUInt32LE(41),
      payload: reply.subarray(49, 49 + reply.readUInt32LE(45)),
    });
  }

  async ack(lease) {
    await this.call(T.ACK_JOB, this.reservation(lease));
    return true;
  }

  // delay: seconds, or undefined to apply the engine's backoff policy.
  async nack(lease, { delay, fail = false } = {}) {
    const tail = Buffer.alloc(9);
    tail.writeUInt8(fail ? 1 : 0, 0);
    tail.writeBigUInt64LE(fail ? 0n : delay == null ? DELAY_FROM_POLICY : BigInt(milliseconds(delay)), 1);
    await this.call(T.NACK_JOB, Buffer.concat([this.reservation(lease), tail]));
    return true;
  }

  retryJob(lease, { delay } = {}) { return this.nack(lease, { delay }); }

  failJob(lease) { return this.nack(lease, { fail: true }); }

  async extendLease(lease, leaseMs = this.leaseMs) {
    const tail = Buffer.alloc(4);
    tail.writeUInt32LE(leaseMs);
    const reply = await this.call(T.EXTEND_LEASE, Buffer.concat([this.reservation(lease), tail]));
    lease.leaseDeadline = reply.readBigUInt64LE(0);
    return lease.leaseDeadline;
  }

  async cancel(jobId) {
    await this.call(T.CANCEL_JOB, u128(uuidToInt(jobId)));
    return true;
  }

  getJob(jobId) { return this.job(jobId); }

  async job(jobId) {
    const r = await this.call(T.GET_JOB, u128(uuidToInt(jobId)));
    return {
      channelId: r.readUInt16LE(16), state: JOB_STATES[r[18]], priority: r[19], attempts: r.readUInt32LE(20),
      maxAttempts: r.readUInt32LE(24), fencingToken: r.readBigUInt64LE(28), leaseDeadline: r.readBigUInt64LE(36),
      scheduledAt: r.readBigUInt64LE(44), createdAt: r.readBigUInt64LE(52), payloadLength: r.readUInt32LE(60),
    };
  }

  async stats(channel = null) {
    const body = Buffer.alloc(3);
    if (channel != null) {
      body[0] = 1;
      body.writeUInt16LE(this.channelId(channel), 1);
    }
    const r = await this.call(T.GET_QUEUE_STATS, body);
    return Object.fromEntries(STATS_FIELDS.map((name, i) => [name, Number(r.readBigUInt64LE(i * 8))]));
  }

  close() {
    if (this.link) this.link.fail('connection closed');
    this.link = null;
  }

  channelId(name) {
    return this.channelIds[name] ?? (crc32(Buffer.from(String(name))) % 65535) + 1;
  }

  reservation(lease) {
    const tail = Buffer.alloc(16);
    tail.writeBigUInt64LE(lease.reservationId, 0);
    tail.writeBigUInt64LE(lease.fencingToken, 8);
    return Buffer.concat([u128(lease.jobId), tail]);
  }

  // Requests are serialized: one in flight per connection.
  call(type, body = Buffer.alloc(0), timeout = this.timeout) {
    const run = () => this.exchange(type, body, timeout);
    const result = this.chain.then(run, run);
    this.chain = result.catch(() => {});
    return result;
  }

  // After a lost connection, only a request that reads is sent again.
  async exchange(type, body, timeout) {
    for (let attempt = 1; ; attempt += 1) {
      if (!this.link || this.link.closed) this.link = await Link.open(this.url, this.timeout);
      this.requestId += 1n;
      try {
        return await this.link.exchange(this.requestId, type, body, timeout);
      } catch (error) {
        if (!(error.lost && READS.has(type) && attempt < 2)) throw error;
      }
    }
  }
}

module.exports = { SolidEngine, SolidEngineError, SolidEngineConnectionError, Lease, crc32Table, uuidToInt, intToUuid };
