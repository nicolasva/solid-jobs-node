'use strict';

const settings = require('./settings');
const catalog = require('./catalog');
const errors = require('./errors');
const { Blueprint } = require('./blueprint');
const { Conductor } = require('./conductor');
const { Engine } = require('./engine');
const { Executor } = require('./executor');
const { FailurePolicy } = require('./failure_policy');
const { InterceptorRegistry } = require('./interceptors');
const { IntegrityCheck } = require('./integrity_check');
const { Publisher } = require('./publisher');
const { Task } = require('./task');
const { Timer } = require('./timer');
const { VERSION } = require('./version');
const Lab = require('./lab');
const recovery = require('./recovery');
const gateway = require('./gateway');
const { Base } = require('./backends/base');
const { Redis } = require('./backends/redis');
const { SolidEngine, SolidEngineConnectionError, SolidEngineError } = require('./backends/solid_engine');
const { Worker } = require('./backends/worker');

module.exports = {
  VERSION,
  Task,
  Blueprint,
  Conductor,
  Engine,
  Executor,
  FailurePolicy,
  InterceptorRegistry,
  IntegrityCheck,
  Publisher,
  Timer,
  Lab,
  recovery,
  gateway,
  Backends: { Base, Redis, SolidEngine, Worker },
  SolidEngine,
  SolidEngineError,
  SolidEngineConnectionError,
  settings,
  configure: settings.configure,
  config: settings.config,
  ...catalog,
  ...errors,
};
