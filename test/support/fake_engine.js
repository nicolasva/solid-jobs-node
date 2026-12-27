'use strict';

// A small SolidEngine in memory, whose answers a test can replace: errors, silence, a cut connection.
const net = require('node:net');
const { crc32Table, uuidToInt } = require('../../lib/backends/solid_engine');

const MAGIC = 0x474e4553;
const NAMES = { 1: 'ping', 2: 'push', 3: 'claim', 4: 'ack', 5: 'nack', 6: 'extend' };
const CODES = { bad_request: 1, not_found: 2, stale_reservation: 3, invalid_state: 4, overloaded: 5, internal: 7, shutting_down: 8 };

const u64 = (value) => { const b = Buffer.alloc(8); b.writeBigUInt64LE(BigInt(value)); return b; };
const u32 = (value) => { const b = Buffer.alloc(4); b.writeUInt32LE(value); return b; };

function frame(type, id, body) {
  const header = Buffer.alloc(20);
  header.writeUInt32LE(MAGIC, 0);
  header.writeUInt8(1, 4);
  header.writeUInt8(type, 5);
  header.writeBigUInt64LE(id, 8);
  header.writeUInt32LE(body.length, 16);
  return Buffer.concat([header, body, u32(crc32Table(Buffer.concat([header, body])))]);
}

class FakeEngine {
  static async open() {
    const engine = new FakeEngine();
    await new Promise((resolve) => engine.server.listen(0, '127.0.0.1', resolve));
    return engine;
  }

  constructor() {
    this.jobs = [];
    this.calls = [];
    this.answers = []; // { on, times, answer }: an error code, 'close', 'silence' or a function that gives a frame
    this.reservations = 0n;
    this.sockets = new Set();
    this.server = net.createServer((socket) => this.serve(socket));
  }

  get url() { return `tcp://127.0.0.1:${this.server.address().port}`; }

  // The next `times` requests of this kind get `answer`; with `after`, the engine has done the work before.
  answer(on, answer, { times = 1, after = false } = {}) {
    const rule = { on, answer, times, after, hits: 0 };
    this.answers.push(rule);
    return rule;
  }

  count(name) { return this.calls.filter((call) => call === name).length; }

  serve(socket) {
    this.sockets.add(socket);
    socket.on('error', () => {});
    socket.on('close', () => this.sockets.delete(socket));
    let buffer = Buffer.alloc(0);
    socket.on('data', (chunk) => {
      buffer = Buffer.concat([buffer, chunk]);
      while (buffer.length >= 24 && buffer.length >= 24 + buffer.readUInt32LE(16)) {
        const size = 24 + buffer.readUInt32LE(16);
        this.reply(socket, buffer[5], buffer.readBigUInt64LE(8), buffer.subarray(20, size - 4));
        buffer = buffer.subarray(size);
      }
    });
  }

  reply(socket, type, id, body) {
    const name = NAMES[type];
    this.calls.push(name);
    const rule = this.answers.find((candidate) => candidate.on === name && candidate.hits < candidate.times);
    if (rule) rule.hits += 1;
    const result = rule && !rule.after ? null : this[name](body);
    if (rule) {
      if (rule.answer === 'close') socket.destroy();
      else if (typeof rule.answer === 'function') socket.write(rule.answer(type, id, body));
      else if (rule.answer !== 'silence') socket.write(this.error(id, rule.answer));
    } else socket.write(typeof result === 'string' ? this.error(id, result) : frame(type | 0x80, id, result));
  }

  error(id, code) {
    const text = Buffer.from(`fake ${code}`);
    const head = Buffer.alloc(6);
    head.writeUInt16LE(CODES[code], 0);
    head.writeUInt32LE(text.length, 2);
    return frame(0xff, id, Buffer.concat([head, text]));
  }

  ping() { return Buffer.alloc(0); }

  push(body) {
    const partition = body.readUInt32LE(31);
    const payload = body.subarray(39 + partition);
    this.add(payload, { id: Buffer.from(body.subarray(0, 16)), channel: body.readUInt16LE(16), maxAttempts: body.readUInt32LE(19), delayMs: Number(body.readBigUInt64LE(23)) });
    return Buffer.concat([body.subarray(0, 16), Buffer.from([0])]);
  }

  add(payload, { id = '00000000-0000-4000-8000-000000000001', channel = null, maxAttempts = 0, delayMs = 0 } = {}) {
    const value = Buffer.isBuffer(id) ? id : Buffer.concat([u64(uuidToInt(id) & 0xffffffffffffffffn), u64(uuidToInt(id) >> 64n)]);
    this.jobs.push({ id: value, payload: Buffer.from(payload), channel, maxAttempts, delayMs, attempts: 0, state: 'ready', extended: 0, delays: [] });
    return this.jobs.at(-1);
  }

  claim(body) {
    const channel = body.readUInt16LE(0);
    const job = this.jobs.find((candidate) => candidate.state === 'ready' && (candidate.channel === null || candidate.channel === channel));
    if (!job) return Buffer.from([0]);
    this.reservations += 1n;
    Object.assign(job, { state: 'claimed', attempts: job.attempts + 1, reservation: this.reservations });
    return Buffer.concat([Buffer.from([1]), job.id, u64(this.reservations), u64(this.reservations), u64(0), u32(job.attempts),
      u32(job.payload.length), job.payload]);
  }

  reserved(body) {
    return this.jobs.find((job) => job.state === 'claimed' && job.id.equals(body.subarray(0, 16)) && job.reservation === body.readBigUInt64LE(16));
  }

  ack(body) {
    const job = this.reserved(body);
    if (!job) return 'stale_reservation';
    job.state = 'completed';
    return Buffer.alloc(0);
  }

  nack(body) {
    const job = this.reserved(body);
    if (!job) return 'stale_reservation';
    job.state = body[32] ? 'dead' : 'ready'; // at once, whatever the delay
    if (job.state === 'ready') job.delays.push(body.readBigUInt64LE(33));
    return Buffer.alloc(0);
  }

  extend(body) {
    const job = this.reserved(body);
    if (!job) return 'stale_reservation';
    job.extended += 1;
    return u64(1);
  }

  close() {
    for (const socket of this.sockets) socket.destroy();
    this.server.close();
  }
}

module.exports = { FakeEngine, frame };
