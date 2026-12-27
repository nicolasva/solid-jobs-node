'use strict';

class SolidJobsError extends Error {
  constructor(message, options) {
    super(message, options);
    this.name = this.constructor.name;
  }
}

class InvalidJobError extends SolidJobsError {}
class InvalidArgumentError extends InvalidJobError {}
class ConfigurationError extends SolidJobsError {}
class ExecutionHalt extends SolidJobsError {}
class NoCapturedTask extends SolidJobsError {}
// The backend of a channel cannot do what is asked, see `backend.supports(capability)`.
class NotSupported extends SolidJobsError {}

// `outcomeUnknown` is true when the command had left and its reply never came: Redis may have run it. A write is
// then not sent again by itself, only the application knows whether it may run twice.
class RedisError extends SolidJobsError {
  constructor(message, { outcomeUnknown = false, ...options } = {}) {
    super(message, options);
    this.outcomeUnknown = outcomeUnknown;
  }
}
class RedisConnectionError extends RedisError {}
class RedisCommandError extends RedisError {}
// The replies do not fit the commands.
class RedisProtocolError extends RedisError {}
// The solid-redis sidecar could not be started or has died.
class GatewayError extends RedisConnectionError {}

module.exports = {
  SolidJobsError,
  InvalidJobError,
  InvalidArgumentError,
  ConfigurationError,
  ExecutionHalt,
  NoCapturedTask,
  NotSupported,
  RedisError,
  RedisConnectionError,
  RedisCommandError,
  RedisProtocolError,
  GatewayError,
};
