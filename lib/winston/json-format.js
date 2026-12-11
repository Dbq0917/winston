/* eslint-disable complexity, max-statements, no-undefined */
/**
 * json-format.js: JSON serialization that preserves Error details.
 *
 * (C) 2010 Charlie Robbins
 * MIT LICENCE
 */

'use strict';

const safeStringify = require('safe-stable-stringify');
const { MESSAGE } = require('triple-beam');
const format = require('logform/format');

function isError(value) {
  return value instanceof Error;
}

function normalizeErrorValue(value, active) {
  if (isError(value)) {
    return errorToObject(value, active);
  }
  return value;
}

function errorToObject(error, active) {
  if (active.has(error)) {
    return '[Circular]';
  }

  active.add(error);

  const result = {};
  const keys = Object.keys(error);
  for (let i = 0; i < keys.length; i += 1) {
    const key = keys[i];
    result[key] = normalizeErrorValue(error[key], active);
  }

  if (result.name === undefined) {
    result.name = error.name || (error.constructor && error.constructor.name) || 'Error';
  }
  if (result.message === undefined) {
    result.message = error.message;
  }
  if (error.stack && result.stack === undefined) {
    result.stack = error.stack;
  }
  if (error.cause !== undefined && result.cause === undefined) {
    result.cause = normalizeErrorValue(error.cause, active);
  }
  if (Array.isArray(error.errors) && result.errors === undefined) {
    result.errors = error.errors.map(item => normalizeErrorValue(item, active));
  }

  active.delete(error);
  return result;
}

function serializeError(error) {
  if (!isError(error)) {
    return error;
  }
  return errorToObject(error, new WeakSet());
}

function errorReplacer(key, value) {
  if (isError(value)) {
    return serializeError(value);
  }
  if (typeof value === 'bigint') {
    return value.toString();
  }
  return value;
}

function createReplacer(userReplacer) {
  return function replacer(key, value) {
    const normalized = isError(value) ? serializeError(value) : value;
    return userReplacer.call(this, key, normalized);
  };
}

function containsError(value) {
  if (isError(value)) {
    return true;
  }
  return Boolean(
    value &&
    typeof value === 'object' &&
    (isError(value.error) || isError(value.cause))
  );
}

const jsonFormat = format((info, options = {}) => {
  const stringify = safeStringify.configure(options);
  let replacer = errorReplacer;

  if (typeof options.replacer === 'function') {
    replacer = createReplacer(options.replacer);
  } else if (options.replacer) {
    replacer = options.replacer;
  } else if (!containsError(info)) {
    info[MESSAGE] = stringify(info, undefined, options.space);
    return info;
  }

  info[MESSAGE] = stringify(info, replacer, options.space);
  return info;
});

module.exports = jsonFormat;
module.exports.errorReplacer = errorReplacer;
module.exports.serializeError = serializeError;
