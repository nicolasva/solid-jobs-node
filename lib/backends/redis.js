'use strict';

const crypto = require('node:crypto');
const keyspace = require('../keyspace');
const { Base } = require('./base');
const { dumpJson } = require('../utilities');

const CAPABILITIES = Object.freeze(['scheduling', 'crash_recovery']);

// The original storage in Redis, behind the backend contract. Publishing goes through the same pipeline as without a
// backend.
class Redis extends Base {
  // owned: the configuration belongs to this adapter (a Redis with its own url) and is closed with it.
  constructor({ config, owned = false }) {
    super();
    this.config = config;
    this.owned = owned;
    this.claimers = new Map();
  }

  get capabilities() { return CAPABILITIES; }

  async enqueue(envelope) {
    const item = { channel: 'default', ...envelope, id: envelope.id || crypto.randomUUID() };
    await this.enqueueMany([item]);
    return { id: item.id, duplicate: false };
  }

  async enqueueMany(envelopes) {
    const { Publisher } = require('../publisher');
    const publisher = new Publisher(this.config);
    await publisher.releasePublications([{ config: this.config, barriers: await publisher.persistRedis(envelopes) }]);
    return [];
  }

  async claim(channel = 'default') {
    return (await this.claimer(String(channel))).next();
  }

  async ack(claim) { return claim.complete(); }

  async retryJob(claim, { delay = 0 } = {}) {
    const pool = await this.config.connect();
    const payload = dumpJson({ ...claim.envelope, channel: claim.channel });
    await pool.idempotentCall('ZADD', keyspace.RETRIES, Date.now() / 1000 + Number(delay ?? 0), payload);
    return claim.complete();
  }

  async recover() { return require('../recovery').call(this.config); }

  close() {
    this.claimers.clear();
    if (this.owned) this.config.close();
  }

  async claimer(channel) {
    const pool = await this.config.connect();
    if (!this.claimers.has(channel)) {
      const { Blueprint } = require('../blueprint');
      const { Claim } = require('../claim');
      const scoped = new Blueprint({ concurrency: 1, channels: [[channel, 1]] });
      Object.assign(scoped, {
        pool, sharedPool: true, logger: this.config.logger, instrumenter: this.config.instrumenter,
        maxCrashes: null, // a program that takes jobs itself has no beat: it looks dead while it works
      });
      this.claimers.set(channel, new Claim(scoped, { identity: this.config.identity, processorId: `backend-${channel}` }));
    }
    return this.claimers.get(channel);
  }
}

module.exports = { Redis };
