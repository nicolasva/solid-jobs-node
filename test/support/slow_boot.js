'use strict';

// The second worker of a server needs a second more than the first one to start.
const { workerData } = require('node:worker_threads');

if (workerData?.processorId === 1) Atomics.wait(new Int32Array(new SharedArrayBuffer(4)), 0, 0, 1000);
