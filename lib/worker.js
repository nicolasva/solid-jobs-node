'use strict';

// Entry point of every worker thread: one isolated V8 context running one Engine loop, or the loop of one worker of
// another backend.
const { parentPort, workerData } = require('node:worker_threads');

const { Blueprint } = require('./blueprint');
const { Engine } = require('./engine');
const settings = require('./settings');
const { Worker } = require('./backends/worker');
const { GatewayError } = require('./errors');
const { registerExports } = require('./task');
const { errorClass, errorMessage, errorText } = require('./utilities');
const { ProxyPool } = require('./warm_ipc');

const inbox = [];
const gateways = new Map();
let proxy = null;
let runner = null;

parentPort.on('message', (message) => {
  if (proxy && proxy.receive(message)) return;
  if (message.type !== 'gateway') {
    inbox.push(message);
    return;
  }
  const { resolve, reject } = gateways.get(message.id);
  gateways.delete(message.id);
  if (message.socket) resolve(message.socket);
  else reject(new GatewayError(message.error));
});

// The sidecar of a Redis that the server itself does not use. The main thread starts it, once for all workers.
function openGateway(redisUrl) {
  return new Promise((resolve, reject) => {
    const id = gateways.size === 0 ? 1 : Math.max(...gateways.keys()) + 1;
    gateways.set(id, { resolve, reject });
    parentPort.postMessage({ type: 'gateway', id, redisUrl });
  });
}

const name = (job) => job && { id: job.id, task: job.task, channel: job.channel };

// The main thread keeps the lease of the running job, see LeaseKeeper, and names this job if the worker ends by itself. The
// release is deferred: the next job replaces the one before, which saves one message per job.
const leases = {
  held: false,
  hold(worker, { id, jobId, reservationId, fencingToken, envelope }) {
    this.held = true;
    const { task, channel } = envelope ?? {};
    parentPort.postMessage({ type: 'lease', lease: { id, jobId, reservationId, fencingToken, task, channel } });
  },
  release() {
    if (this.held) parentPort.postMessage({ type: 'lease', lease: null });
    this.held = false;
  },
  close() {},
};

// What the main thread says about this worker, which ends.
const describe = (error) => ({ errorClass: errorClass(error), errorMessage: errorMessage(error), text: errorText(error) });

async function main() {
  const { snapshot, processorId, backend, warmIpc } = workerData;
  const config = settings.useConfig(Blueprint.fromSnapshot(snapshot));
  config.gatewayProvider = openGateway;
  // With several sidecars each worker keeps to one, so the load is spread deterministically.
  if (snapshot.gatewaySockets && snapshot.gatewaySockets.length > 1 && !snapshot.warmIpc) {
    config.gatewaySocket = snapshot.gatewaySockets[processorId % snapshot.gatewaySockets.length];
  }
  if (warmIpc) {
    proxy = new ProxyPool(parentPort);
    config.pool = proxy;
  }
  try {
    // User files may call configure() (callbacks, interceptors) and export the Task classes to run.
    for (const entry of snapshot.requires) registerExports(require(entry));
    if (backend) {
      runner = new Worker(config, { backendName: backend.name, channels: backend.channels, processorId, leases });
    } else {
      await config.connect();
      const report = (message) => parentPort.postMessage(message);
      runner = new Engine(config, { identity: snapshot.identity, processorId, report });
    }
  } catch (error) {
    parentPort.postMessage({ type: 'failed', processorId, failure: describe(error) });
    return;
  }

  parentPort.postMessage({ type: 'ready', processorId });
  const result = await runner.run({ drain: () => inbox.splice(0) });
  parentPort.postMessage({ type: 'stopped', processorId, ...result });
}

main().then(() => process.exit(0), (error) => {
  parentPort.postMessage({ type: 'crashed', failure: { ...describe(error), job: name(runner?.job) } });
  process.exit(1);
});
