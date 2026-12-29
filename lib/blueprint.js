'use strict';

const os = require('node:os');
const path = require('node:path');
const gateway = require('./gateway');
const keyspace = require('./keyspace');
const { ConfigurationError, RedisCommandError, RedisError } = require('./errors');
const { NullInstrumenter } = require('./instrumentation');
const { InterceptorRegistry } = require('./interceptors');
const { GatewayPool } = require('./ipc');
const { Redis } = require('./backends/redis');
const { SolidEngine } = require('./backends/solid_engine');
const { randomHex } = require('./utilities');

const DEFAULT_TASK_OPTIONS = { channel: 'default', max_failures: 25 };
const CHANNEL_ORDERS = ['priority', 'weighted', 'shuffle'];
const REDIS_ADAPTERS = ['redis', 'solid_redis'];
const KEYSPACE_PROBE_TTL_MS = 30_000;
const LEVELS = { debug: 10, info: 20, warn: 30, error: 40, silent: 100 };

function createLogger(level = 'warn') {
  const threshold = LEVELS[level] ?? LEVELS.warn;
  const write = (name) => (message) => {
    if (LEVELS[name] >= threshold) process.stderr.write(`${new Date().toISOString()} ${name.toUpperCase()} solid_jobs ${message}\n`);
  };
  return { level, debug: write('debug'), info: write('info'), warn: write('warn'), error: write('error') };
}

function normalizeChannels(values) {
  const list = typeof values === 'string' ? [values] : values;
  return list.map((value) => {
    let name;
    let weight = 1;
    if (Array.isArray(value)) [name, weight = 1] = value;
    else if (value && typeof value === 'object') ({ name, weight = 1 } = value);
    else if (typeof value === 'string' && value.includes(',')) {
      const [head, tail] = value.split(',');
      name = head;
      weight = tail;
    } else name = value;
    name = String(name);
    weight = Number(weight);
    if (!Number.isInteger(weight) || weight <= 0) throw new ConfigurationError('Channel weight must be a positive integer');
    return [name, weight];
  });
}

const camelCase = (name) => name.replace(/_([a-z])/g, (_, letter) => letter.toUpperCase());

// The server and the database of a Redis URL, without its credentials.
function redisServerOf(redisUrl) {
  if (!/^rediss?:/.test(redisUrl) || !URL.canParse(redisUrl)) return redisUrl;
  const { protocol, hostname, port, pathname } = new URL(redisUrl);
  return `${protocol}//${hostname}:${port || 6379}/${Number(pathname.slice(1)) || 0}`;
}

// An address that can be shown: without the user and the password.
function redisAddress(redisUrl) {
  return redisServerOf(redisUrl).replace(/\/\/[^/]*@/, '//');
}

class Blueprint {
  constructor({ redisUrl, concurrency = 5, channels = ['default'], gatewaySocket } = {}) {
    this.redisUrl = redisUrl || process.env.REDIS_URL || 'redis://127.0.0.1:6379/0';
    this.gatewaySocket = gatewaySocket || process.env.SOLID_JOBS_GATEWAY_SOCKET || null;
    this.rubyCommand = (process.env.SOLID_JOBS_RUBY || 'ruby').split(/\s+/).filter(Boolean);
    this.concurrency = Number(concurrency);
    this.channelEntries = normalizeChannels(channels);
    this.defaultTaskOptions = { ...DEFAULT_TASK_OPTIONS };
    this.publishInterceptors = new InterceptorRegistry();
    this.executeInterceptors = new InterceptorRegistry();
    this.onComplexArguments = 'raise'; // 'raise' | 'warn' | 'ignore'
    this.pollIntervalAverage = 5.0;
    this.shutdownTimeout = 25.0;
    this.channelOrder = 'weighted';
    this.reliableFetch = true;
    this.retryBaseDelay = 15.0;
    this.retryMaxDelay = 3600.0;
    this.maxCrashes = 3;
    this.mixed = false; // set in the threads of a server that also has channels of another backend than Redis
    this.discardedLimit = 10_000;
    this.discardedRetention = 180 * 24 * 60 * 60;
    this.logger = createLogger(process.env.SOLID_JOBS_LOG_LEVEL || 'warn');
    this.identity = `${os.hostname()}:${process.pid}:${randomHex(6)}`;
    this.instrumenter = new NullInstrumenter();
    this.requires = [];
    this.callbacks = {};
    this.pool = null;
    this.sharedPool = false;
    // Where the jobs are stored: 'redis' (through solid-redis), 'solid_engine' (at `url`), or a name of `backends`.
    this.backend = 'redis';
    this.url = null;
    this.definitions = new Map();
    this.routes = new Map();
    this.adapters = new Map();
    this.keyspaceProbes = new Map();
    this.gatewaySockets = null;
    this.gatewayProvider = null; // `(redisUrl) => Promise<socketPath>`, set in the threads that start no sidecar
    this.reopenGateway = null; // set once this configuration has opened its own sidecar
    // Ruby sidecar processes; null = automatic (min(concurrency, 4), 1 with warm IPC)
    this.gatewayProcesses = Number(process.env.SOLID_JOBS_GATEWAY_PROCESSES) > 0 ? Math.floor(Number(process.env.SOLID_JOBS_GATEWAY_PROCESSES)) : null;
    // Reserve the next job while the current one runs (a second, fully independent claim slot per worker)
    this.prefetch = ['1', 'true'].includes(process.env.SOLID_JOBS_PREFETCH);
    this.warmIpc = false; // multiplex all worker Redis traffic over the main thread's single connection
  }

  get channels() {
    return this.channelEntries.map(([name]) => name);
  }

  set channels(values) {
    this.channelEntries = normalizeChannels(values);
  }

  get channelOrder() {
    return this.order;
  }

  set channelOrder(value) {
    if (!CHANNEL_ORDERS.includes(value)) throw new ConfigurationError(`channelOrder must be one of ${CHANNEL_ORDERS.join(', ')}`);
    this.order = value;
  }

  // How many times a job comes back after its server or its worker has ended while it was running. After one more, it goes
  // to the discarded tasks. null: each time.
  get maxCrashes() {
    return this.crashLimit;
  }

  set maxCrashes(value) {
    if (value !== null && !(Number.isSafeInteger(value) && value >= 0)) {
      throw new ConfigurationError('maxCrashes must be null or an integer that is not negative');
    }
    this.crashLimit = value;
  }

  // Named backends: { name: { adapter: 'redis' | 'solid_engine', url, ... } }.
  get backends() {
    return Object.fromEntries(this.definitions);
  }

  set backends(definitions) {
    this.closeAdapters();
    this.definitions = new Map(Object.entries(definitions || {}).map(([name, options]) => [
      name, Object.fromEntries(Object.entries(options).map(([key, value]) => [camelCase(key), value]))]));
  }

  // The channels that do not use the default backend: { bulk: 'solid_engine' }.
  get channelBackends() {
    return Object.fromEntries(this.routes);
  }

  set channelBackends(mapping) {
    this.routes = new Map(Object.entries(mapping || {}).map(([channel, name]) => [channel, String(name)]));
  }

  backendNameFor(channel) {
    return this.routes.get(String(channel)) ?? this.backend;
  }

  isRedisBackend(name) {
    return REDIS_ADAPTERS.includes(this.definitions.get(name)?.adapter || name);
  }

  // True when a channel can leave the Redis of `redisUrl`.
  routed() {
    return this.routes.size > 0 || !this.isRedisBackend(this.backend) || Boolean(this.definitions.get(this.backend)?.url);
  }

  // The channels served by the Redis workers, and those served by other backends.
  get redisChannelEntries() {
    return this.channelEntries.filter(([channel]) => this.isRedisBackend(this.backendNameFor(channel)));
  }

  get engineChannelEntries() {
    return this.channelEntries.filter(([channel]) => !this.isRedisBackend(this.backendNameFor(channel)));
  }

  // The adapter of a backend. It is shared by this configuration; `buildBackend` makes a new one.
  backendAdapter(name) {
    if (!this.adapters.has(name)) this.adapters.set(name, this.buildBackend(name));
    return this.adapters.get(name);
  }

  backendAdapterFor(channel) {
    return this.backendAdapter(this.backendNameFor(channel));
  }

  // The SolidEngine adapter, null when none is configured.
  get engineBackend() {
    const name = [...this.definitions.keys(), this.backend, ...this.routes.values()].find((item) => !this.isRedisBackend(item));
    return name === undefined ? null : this.backendAdapter(name);
  }

  buildBackend(name) {
    const { adapter = name, ...options } = this.definitions.get(name) || {};
    if (REDIS_ADAPTERS.includes(adapter)) {
      if (!options.url) return new Redis({ config: this });
      const derived = new Blueprint({ redisUrl: options.url, concurrency: this.concurrency });
      derived.gatewaySocket = null;
      derived.gatewayProcesses = 1;
      for (const key of ['rubyCommand', 'gatewayProvider', 'logger', 'instrumenter']) derived[key] = this[key];
      return new Redis({ config: derived, owned: true });
    }
    if (adapter !== 'solid_engine') throw new ConfigurationError(`Unknown backend adapter ${adapter} for ${name}`);
    const url = options.url || this.url || process.env.SOLID_ENGINE_URL;
    if (!url) throw new ConfigurationError(`SolidEngine backend ${name} needs a url`);
    return new SolidEngine({ ...options, url });
  }

  // True when the due jobs of this channel stay in the Redis of `redisUrl`, so the scheduler can promote them
  // atomically: the backend of the channel is a Redis without its own `url`, or with one that reaches the same server
  // and database. The scheduler holds the due jobs of any other channel in place (see HeldTasks).
  async localRedisChannel(channel) {
    if (!this.routed()) return true;
    const name = this.backendNameFor(channel);
    if (!this.isRedisBackend(name)) return false;
    return !this.definitions.get(name)?.url || await this.compareRedisKeyspace(name) === 'same';
  }

  // The served channels whose jobs are in another Redis than the one of `redisUrl`, the only one that the workers read:
  // [[channel, backend, address]]. A Redis that could not be compared is left out: a warning has said so.
  async channelsOfAnotherRedis() {
    const elsewhere = [];
    for (const [channel] of this.redisChannelEntries) {
      const name = this.backendNameFor(channel);
      if (this.definitions.get(name)?.url && await this.compareRedisKeyspace(name) === 'other') {
        elsewhere.push([channel, name, redisAddress(this.backendAdapter(name).config.redisUrl)]);
      }
    }
    return elsewhere;
  }

  // The URLs are compared first. A URL written differently for the same keyspace (localhost instead of 127.0.0.1) is
  // recognised by a short-lived probe key, written through the primary connection and read through the one of the
  // backend. The answer is 'same', 'other' or, if the probe cannot run (for example an ACL that refuses its key),
  // 'unknown': only the jobs of this backend are held then.
  async compareRedisKeyspace(name) {
    const target = this.backendAdapter(name).config;
    if (redisServerOf(target.redisUrl) === redisServerOf(this.redisUrl)) return 'same';
    const cached = this.keyspaceProbes.get(name);
    if (cached && cached.until > performance.now()) return cached.answer;
    const answer = await this.probeKeyspace(name, target);
    this.keyspaceProbes.set(name, { answer, until: performance.now() + KEYSPACE_PROBE_TTL_MS });
    return answer;
  }

  async probeKeyspace(name, target) {
    const token = randomHex(16);
    const key = `${keyspace.PROBE_PREFIX}${token}`;
    const pool = await this.connect();
    try {
      await pool.call('SET', key, token, 'PX', 10_000);
    } catch (error) {
      if (!(error instanceof RedisCommandError)) throw error;
      return this.unknownKeyspace(name, error);
    }
    try {
      return (await (await target.connect()).call('GET', key)) === token ? 'same' : 'other';
    } catch (error) {
      if (!(error instanceof RedisError)) throw error;
      return this.unknownKeyspace(name, error);
    } finally {
      await pool.call('DEL', key).catch(() => {});
    }
  }

  unknownKeyspace(name, error) {
    this.logger.warn(`SolidJobs could not compare the keyspace of Redis backend ${name} with the primary one through a `
      + `${keyspace.PROBE_PREFIX}* key (${error.name}: ${error.message}); the due jobs of this backend are held, and the `
      + `comparison is repeated after ${KEYSPACE_PROBE_TTL_MS / 1000} s. If this backend is another Redis, this server `
      + 'does not run its jobs');
    return 'unknown';
  }

  sidecarCount() {
    if (this.gatewayProcesses) return this.gatewayProcesses;
    return this.warmIpc ? 1 : Math.min(Math.max(1, Number(this.concurrency) || 1), 4);
  }

  // Starts (once per process) the Ruby sidecar if needed and opens this thread's gateway connection.
  async connect() {
    if (this.pool) return this.pool;
    if (!this.gatewaySocket && this.gatewayProvider) {
      this.reopenGateway = () => this.gatewayProvider(this.redisUrl);
      this.gatewaySocket = await this.reopenGateway();
    } else if (!this.gatewaySocket) {
      this.reopenGateway = () => gateway.ensure(this.redisUrl, this.rubyCommand);
      this.gatewaySockets = await gateway.ensureMany(this.redisUrl, this.rubyCommand, this.sidecarCount());
      [this.gatewaySocket] = this.gatewaySockets;
    }
    if (!this.pool) this.pool = new GatewayPool(this.gatewaySocket, { reopen: this.reopenGateway });
    return this.pool;
  }

  get redisPool() {
    if (this.pool) return this.pool;
    if (!this.gatewaySocket) throw new ConfigurationError('Redis is not connected: call `await config.connect()` first');
    this.pool = new GatewayPool(this.gatewaySocket, { reopen: this.reopenGateway });
    return this.pool;
  }

  on(event, callback) {
    (this.callbacks[event] ||= []).push(callback);
    return this;
  }

  async fire(event, ...args) {
    for (const callback of this.callbacks[event] || []) await callback(...args);
  }

  closeAdapters() {
    for (const adapter of this.adapters.values()) adapter.close();
    this.adapters.clear();
    this.keyspaceProbes.clear();
  }

  close() {
    this.closeAdapters();
    if (this.pool) {
      if (!this.sharedPool) this.pool.close();
      this.pool = null;
    }
  }

  // Plain data that crosses to worker threads (functions and class instances cannot).
  snapshot() {
    return {
      redisUrl: this.redisUrl,
      gatewaySocket: this.gatewaySocket,
      gatewaySockets: this.gatewaySockets,
      rubyCommand: this.rubyCommand,
      concurrency: this.concurrency,
      channelEntries: this.redisChannelEntries,
      backend: this.backend,
      url: this.url,
      backends: this.backends,
      channelBackends: this.channelBackends,
      defaultTaskOptions: this.defaultTaskOptions,
      onComplexArguments: this.onComplexArguments,
      pollIntervalAverage: this.pollIntervalAverage,
      shutdownTimeout: this.shutdownTimeout,
      channelOrder: this.channelOrder,
      reliableFetch: this.reliableFetch,
      retryBaseDelay: this.retryBaseDelay,
      retryMaxDelay: this.retryMaxDelay,
      maxCrashes: this.maxCrashes,
      mixed: this.engineChannelEntries.length > 0,
      discardedLimit: this.discardedLimit,
      discardedRetention: this.discardedRetention,
      identity: this.identity,
      warmIpc: this.warmIpc,
      gatewayProcesses: this.gatewayProcesses,
      prefetch: this.prefetch,
      logLevel: this.logger.level,
      requires: this.requires.map((entry) => resolveRequire(entry)),
    };
  }

  static fromSnapshot(snapshot) {
    const blueprint = new Blueprint({
      redisUrl: snapshot.redisUrl,
      concurrency: snapshot.concurrency,
      channels: snapshot.channelEntries,
      gatewaySocket: snapshot.gatewaySocket,
    });
    for (const key of ['rubyCommand', 'defaultTaskOptions', 'onComplexArguments', 'pollIntervalAverage',
      'shutdownTimeout', 'channelOrder', 'reliableFetch', 'retryBaseDelay', 'retryMaxDelay', 'maxCrashes', 'mixed', 'discardedLimit',
      'discardedRetention', 'identity', 'requires', 'warmIpc', 'prefetch', 'gatewayProcesses', 'gatewaySockets',
      'backend', 'url', 'backends', 'channelBackends']) {
      blueprint[key] = snapshot[key];
    }
    blueprint.logger = createLogger(snapshot.logLevel);
    return blueprint;
  }
}

// Worker threads resolve task files themselves, so hand them absolute paths (or package names as-is).
function resolveRequire(entry) {
  if (path.isAbsolute(entry)) return entry;
  if (entry.startsWith('.') || entry.endsWith('.js') || entry.endsWith('.cjs') || entry.endsWith('.mjs')) {
    return path.resolve(process.cwd(), entry);
  }
  try {
    return require.resolve(entry, { paths: [process.cwd()] });
  } catch {
    return entry;
  }
}

module.exports = { Blueprint, createLogger, normalizeChannels, redisAddress, resolveRequire, DEFAULT_TASK_OPTIONS };
