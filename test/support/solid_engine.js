'use strict';

// A real solid-engine-server on its own Unix socket (set SOLID_ENGINE_BIN).
const fs = require('node:fs');
const net = require('node:net');
const os = require('node:os');
const path = require('node:path');
const { spawn } = require('node:child_process');
const { sleep } = require('../../lib/utilities');

const BIN = process.env.SOLID_ENGINE_BIN;

const accepts = (socket) => new Promise((resolve) => {
  const client = net.connect(socket, () => resolve(true));
  client.on('error', () => resolve(false));
  client.end();
});

// The file of the socket exists a moment before the server listens.
async function untilItListens(socket, child) {
  const limit = Date.now() + 30_000;
  while (!await accepts(socket)) {
    if (child.exitCode !== null || Date.now() > limit) {
      child.kill('SIGKILL');
      throw new Error('solid-engine-server did not start');
    }
    await sleep(20);
  }
}

class SolidEngineServer {
  // durable: jobs survive the end of the server
  static async start({ durable = false } = {}) {
    const server = new SolidEngineServer(durable);
    await server.boot();
    return server;
  }

  constructor(durable) {
    this.directory = fs.mkdtempSync(path.join(os.tmpdir(), 'solid-engine-test-'));
    this.socket = path.join(this.directory, 'engine.sock');
    this.file = path.join(this.directory, 'marks');
    fs.writeFileSync(this.file, '');
    const storage = durable ? `[storage]\ndurability = "strict"\ndata_dir = "${path.join(this.directory, 'data')}"\n` : '';
    fs.writeFileSync(path.join(this.directory, 'engine.toml'), `[server]\nunix_socket = "${this.socket}"\ntcp_addr = "127.0.0.1:0"\n${storage}`);
  }

  get url() { return `unix://${this.socket}`; }

  // The lines that the Marked jobs have written.
  get marks() { return fs.readFileSync(this.file, 'utf8').split('\n').filter(Boolean); }

  async boot() {
    fs.rmSync(this.socket, { force: true });
    this.process = spawn(BIN, ['--config', path.join(this.directory, 'engine.toml')], { stdio: 'ignore' });
    await untilItListens(this.socket, this.process);
  }

  async end(signal = 'SIGTERM') {
    const { process: child } = this;
    if (child.exitCode !== null || child.signalCode !== null) return;
    const exited = new Promise((resolve) => child.once('exit', resolve));
    child.kill(signal);
    await exited;
  }

  async close() {
    await this.end();
    fs.rmSync(this.directory, { recursive: true, force: true });
  }
}

module.exports = { SolidEngineServer, untilItListens, engineTest: { skip: !BIN && 'SOLID_ENGINE_BIN not set' } };
