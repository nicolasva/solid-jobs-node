'use strict';

// An application that stops the server that its hook receives.
const { isMainThread } = require('node:worker_threads');

if (isMainThread) require('../../lib').config().on('startup', (server) => server.stop());
