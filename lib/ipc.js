'use strict';

// Client side of the Unix-socket protocol spoken by solid_redis_gateway.rb.
// Node never speaks RESP: commands go out as JSON lines to the Ruby sidecar, which executes them through the
// `solid-redis` gem. Each pool owns one socket (one Redis connection inside the sidecar); requests are written
// immediately and replies are matched in order, so concurrent callers stay correct.

const { isUtf8 } = require('node:buffer');
const net = require('node:net');
const { RedisCommandError, RedisConnectionError, RedisProtocolError } = require('./errors');

const CONNECTION_ERRORS = new Set(['ConnectionError', 'TimeoutError', 'FailoverError', 'CheckoutTimeoutError']);
const MAX_LINE_BYTES = 64 * 1024 * 1024; // the limit of the sidecar

// Bytes that are not text cross the JSON protocol in base64.
function toArgument(value) {
  if (typeof value === 'boolean') throw new TypeError('Redis arguments cannot be booleans');
  if (value === null || value === undefined) throw new TypeError('Redis arguments cannot be null or undefined');
  if (Buffer.isBuffer(value)) return isUtf8(value) ? value.toString('utf8') : { base64: value.toString('base64') };
  return String(value);
}

function toCommand(command) {
  if (!command || command.length === 0) throw new TypeError('empty Redis command');
  return command.map(toArgument);
}

// The strings of an exact reply that are not valid UTF-8, as Buffers.
function fromExact(value) {
  if (Array.isArray(value)) return value.map(fromExact);
  if (value && typeof value === 'object' && typeof value.base64 === 'string') return Buffer.from(value.base64, 'base64');
  return value;
}

function redisError(details = {}) {
  const message = details.message || 'unknown gateway error';
  const options = { outcomeUnknown: Boolean(details.outcome_unknown) };
  if (CONNECTION_ERRORS.has(details.class)) return new RedisConnectionError(message, options);
  if (details.class === 'ProtocolError') return new RedisProtocolError(message, options);
  return new RedisCommandError(message, options);
}

class Connection {
  constructor(socket, timeoutMs) {
    this.socket = socket;
    this.timeoutMs = timeoutMs;
    this.pending = [];
    this.chunks = [];
    this.closed = false;
    socket.setEncoding('utf8');
    socket.on('data', (chunk) => this.onData(chunk));
    socket.on('error', (error) => this.fail(error));
    socket.on('close', () => this.fail(new Error('gateway closed the connection')));
    socket.unref();
  }

  static connect(path, timeoutMs) {
    return new Promise((resolve, reject) => {
      const socket = net.connect({ path });
      const onError = (error) => reject(error);
      socket.once('error', onError);
      socket.once('connect', () => {
        socket.removeListener('error', onError);
        resolve(new Connection(socket, timeoutMs));
      });
    });
  }

  request(line) {
    return new Promise((resolve, reject) => {
      if (this.closed) {
        reject(new RedisConnectionError('gateway request failed: the connection is closed'));
        return;
      }
      const entry = { resolve, reject, timer: null, sent: false };
      entry.timer = setTimeout(() => this.fail(new Error(`gateway request timed out after ${this.timeoutMs}ms`)),
        this.timeoutMs);
      this.pending.push(entry);
      if (this.pending.length === 1) this.socket.ref();
      // The sidecar ignores a line that it did not receive completely.
      this.socket.write(`${line}\n`, (error) => { if (!error) entry.sent = true; });
    });
  }

  onData(chunk) {
    let newline = chunk.indexOf('\n');
    if (newline === -1) {
      this.chunks.push(chunk);
      return;
    }
    let rest = chunk;
    while (newline !== -1) {
      const line = this.chunks.join('') + rest.slice(0, newline);
      this.chunks = [];
      rest = rest.slice(newline + 1);
      this.reply(line);
      newline = rest.indexOf('\n');
    }
    if (rest) this.chunks.push(rest);
  }

  // Replies are matched by their order: one that cannot be read, or that nobody has asked for, ends the connection.
  reply(line) {
    if (this.closed) return;
    const entry = this.pending[0];
    let reply;
    try {
      reply = JSON.parse(line);
    } catch {
      this.fail(new Error('the reply of the gateway cannot be read'));
      return;
    }
    if (!entry) {
      this.fail(new Error('unexpected reply of the gateway'));
      return;
    }
    this.pending.shift();
    clearTimeout(entry.timer);
    if (this.pending.length === 0) this.socket.unref();
    entry.resolve(reply);
  }

  fail(error) {
    if (this.closed) return;
    this.closed = true;
    const pending = this.pending;
    this.pending = [];
    for (const entry of pending) {
      clearTimeout(entry.timer);
      entry.reject(new RedisConnectionError(`gateway request failed: ${error.message}`, { outcomeUnknown: entry.sent }));
    }
    this.socket.destroy();
  }

  close() {
    this.fail(new Error('connection closed'));
  }
}

class Pipeline {
  constructor() {
    this.commands = [];
  }

  call(...command) {
    this.commands.push(toCommand(command));
    return this;
  }

  // See RedisPool#idempotentCall. The pipeline is only sent again if all its commands may be.
  idempotentCall(...command) {
    const [name, ...args] = toCommand(command);
    this.commands.push({ command: name, args, idempotent: true });
    return this;
  }
}

// What both kinds of pools share: the commands, over `send(payload)`.
class RedisPool {
  async call(...command) {
    return this.execute(command);
  }

  // A command that may run twice: it is sent again when its reply is lost.
  async idempotentCall(...command) {
    return this.execute(command, { idempotent: true });
  }

  // exact: the strings of the reply that are not valid UTF-8 come back as Buffers, instead of losing their bad bytes.
  async execute(command, { idempotent = false, exact = false } = {}) {
    const [name, ...args] = toCommand(command);
    const payload = { command: name, args };
    if (idempotent) payload.idempotent = true;
    if (!exact) return this.send(payload);
    payload.exact = true;
    return fromExact(await this.send(payload));
  }

  // Runs `build(pipeline)` then sends all collected commands in one round trip; resolves to the replies.
  async pipelined(build, { exact = false } = {}) {
    const pipeline = new Pipeline();
    await build(pipeline);
    if (pipeline.commands.length === 0) return [];
    if (!exact) return this.send({ pipeline: pipeline.commands });
    return fromExact(await this.send({ pipeline: pipeline.commands, exact: true }));
  }
}

class GatewayPool extends RedisPool {
  // reopen: `() => Promise<socketPath>`, for a process that has to start its own sidecar again when it has died.
  constructor(socketPath, { timeoutMs = 30_000, reopen = null } = {}) {
    super();
    this.socketPath = socketPath;
    this.timeoutMs = timeoutMs;
    this.reopen = reopen;
    this.connection = null;
    this.connecting = null;
    this.closed = false;
  }

  close() {
    this.closed = true;
    const connection = this.connection;
    this.connection = null;
    this.connecting = null;
    if (connection) connection.close();
  }

  async getConnection() {
    if (this.connection && !this.connection.closed) return this.connection;
    if (this.closed) throw new RedisConnectionError('Redis pool is closed');
    if (!this.connecting) {
      this.connecting = this.open().then(
        (connection) => {
          this.connection = connection;
          this.connecting = null;
          return connection;
        },
        (error) => {
          this.connecting = null;
          throw new RedisConnectionError(`cannot reach gateway at ${this.socketPath}: ${error.message}`);
        });
    }
    return this.connecting;
  }

  async open() {
    try {
      return await Connection.connect(this.socketPath, this.timeoutMs);
    } catch (error) {
      if (!this.reopen) throw error;
      this.socketPath = await this.reopen();
      return Connection.connect(this.socketPath, this.timeoutMs);
    }
  }

  async send(payload) {
    const line = JSON.stringify(payload);
    // Refused here: the sidecar would close the connection, and the other callers would lose their replies.
    if (line.length > MAX_LINE_BYTES / 3 && Buffer.byteLength(line) >= MAX_LINE_BYTES) {
      throw new RedisCommandError(`the request is larger than ${MAX_LINE_BYTES} bytes`);
    }
    const connection = await this.getConnection();
    const reply = await connection.request(line);
    if (reply.status === 'OK') return reply.data === undefined ? null : reply.data;
    throw redisError(reply.error);
  }
}

module.exports = { GatewayPool, Pipeline, RedisPool, redisError, toCommand };
