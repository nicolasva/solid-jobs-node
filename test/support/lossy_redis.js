'use strict';

// A relay in front of Redis that loses requests or replies, as a broken connection does, or answers an error itself.
const net = require('node:net');

class LossyRedis {
  static open(redisUrl) {
    const relay = new LossyRedis(new URL(redisUrl));
    return new Promise((resolve) => relay.server.listen(0, '127.0.0.1', () => resolve(relay)));
  }

  constructor(target) {
    this.target = target;
    this.rules = [];
    this.seen = [];
    this.sockets = new Set();
    this.server = net.createServer((client) => this.relay(client));
  }

  get url() {
    return `redis://127.0.0.1:${this.server.address().port}${this.target.pathname}`;
  }

  // The next `times` requests that contain `match` are cut before Redis gets them...
  loseRequest(match, times = 1) { return this.rule('request', match, times); }

  // ... or after Redis has run them...
  loseReply(match, times = 1) { return this.rule('reply', match, times); }

  // ... or are answered with this error, and Redis does not get them.
  refuse(match, message, times = 1) { return this.rule('error', match, times, message); }

  // The next request that contains `match` is cut, and Redis gets it `delay` ms later.
  delay(match, delay) { return Object.assign(this.rule('late', match, 1), { delay, arrived: false }); }

  rule(kind, match, times, message) {
    const rule = { kind, match, times, message, hits: 0 };
    this.rules.push(rule);
    return rule;
  }

  relay(client) {
    const { port, hostname } = this.target;
    const redis = net.connect({ port: Number(port), host: hostname });
    for (const socket of [client, redis]) {
      this.sockets.add(socket);
      socket.on('error', () => {});
      socket.on('close', () => { this.sockets.delete(socket); client.destroy(); redis.destroy(); });
    }
    let loseNext = false;
    client.on('data', (chunk) => {
      const text = chunk.toString('latin1');
      this.seen.push(text);
      const rule = this.rules.find((candidate) => candidate.hits < candidate.times && text.includes(candidate.match));
      if (!rule) {
        redis.write(chunk);
        return;
      }
      rule.hits += 1;
      if (rule.kind === 'late') setTimeout(() => this.deliver(chunk, rule), rule.delay);
      if (['request', 'late'].includes(rule.kind)) client.destroy();
      else if (rule.kind === 'error') client.write(`-${rule.message}\r\n`);
      else {
        loseNext = true;
        redis.write(chunk);
      }
    });
    redis.on('data', (chunk) => {
      if (loseNext) client.destroy();
      else client.write(chunk);
    });
  }

  // Over a connection of its own: the one of the request has gone.
  deliver(chunk, rule) {
    const { port, hostname, pathname } = this.target;
    const redis = net.connect({ port: Number(port), host: hostname });
    this.sockets.add(redis);
    redis.on('error', () => {});
    redis.once('data', () => { // the database is selected
      redis.once('data', () => { rule.arrived = true; });
      redis.write(chunk);
    });
    redis.write(`SELECT ${pathname.slice(1)}\r\n`);
  }

  close() {
    for (const socket of this.sockets) socket.destroy();
    this.server.close();
  }
}

module.exports = { LossyRedis };
