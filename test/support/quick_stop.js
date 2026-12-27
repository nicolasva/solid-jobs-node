'use strict';

// The command with a short grace, for the tests of its end.
const conductor = require('../../lib/conductor');

conductor.Conductor = class extends conductor.Conductor {
  constructor(config) { super(config, { stopGrace: 0.3 }); }
};
require('../../lib/console').main().then((code) => process.exit(code));
