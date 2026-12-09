/**
 * dedupe.js: Lossless flood protection for repeated log signatures.
 *
 * The first occurrence of a dedupeable signature is forwarded immediately.
 * Later identical occurrences are counted in memory instead of being written
 * individually. Cumulative counts are emitted as summary records on a fixed
 * interval, when the episode goes idle, when flushed manually, and when the
 * transport ends. New signatures are never aggregated away.
 */

'use strict';

/* eslint-disable complexity, max-statements, max-params, callback-return */

const safeStableStringify = require('safe-stable-stringify');
const { LEVEL, MESSAGE, SPLAT } = require('triple-beam');
const TransportStream = require('winston-transport');

const DEFAULT_DEDUPE_LEVELS = ['error'];
const DEFAULT_SUMMARY_LEVEL = 'warn';
const DEFAULT_WINDOW_MS = 5000;
const DEFAULT_REPORT_INTERVAL_MS = 1000;
const DEFAULT_MAX_GROUPS = 10000;

function stringifyValue(value) {
  try {
    return safeStableStringify(value);
  } catch {
    return JSON.stringify({ message: String(value) });
  }
}

function getLevel(info) {
  return (info && (info[LEVEL] || info.level)) || 'unknown';
}

function findError(info) {
  if (!info) {
    return null;
  }
  if (info instanceof Error || info.message instanceof Error) {
    return info instanceof Error ? info : info.message;
  }

  const splat = info[SPLAT];
  if (Array.isArray(splat)) {
    for (const value of splat) {
      if (value instanceof Error) {
        return value;
      }
    }
  }
  return null;
}

function toPositiveNumber(value, fallback) {
  const number = Number(value);
  return Number.isFinite(number) && number > 0 ? number : fallback;
}

function toNonNegativeNumber(value, fallback) {
  const number = Number(value);
  return Number.isFinite(number) && number >= 0 ? number : fallback;
}

function getConfiguredTargets(options) {
  if (Array.isArray(options.targets)) {
    return options.targets;
  }
  if (options.target) {
    return [options.target];
  }
  return [];
}

/**
 * Builds the stable signature used to recognize the same error. The default
 * key includes the level, error name, message, and full stack. Use
 * `keyGenerator` when dynamic fields such as request IDs should be ignored or
 * when a application-specific error code is the intended grouping key.
 * @param {Object} info Winston info object.
 * @returns {string} Stable dedupe key.
 */
function defaultKeyGenerator(info) {
  const level = getLevel(info);
  const error = findError(info);
  const errorName = (info && info.name) || (error && error.name) || 'Error';
  let message = info && info.message;

  if (message !== null && typeof message === 'object') {
    message = stringifyValue(message);
  }
  if (message === null || typeof message === 'undefined') {
    message = '';
  }

  const stack = (info && info.stack) || (error && error.stack) || '';
  const errorMessage = error ? error.message : '';
  return [
    level,
    errorName,
    String(message),
    String(errorMessage),
    String(stack)
  ].join('\u0000');
}

/**
 * Normalizes a persistence target to a small write interface.
 * @param {*} target Function, Winston transport, or Writable stream.
 * @param {number} index Option index used in validation errors.
 * @returns {{target: *, write: Function}} Normalized sink.
 */
function createTargetSink(target, index) {
  if (typeof target === 'function') {
    return {
      target,
      write(record, callback) {
        let settled = false;
        const done = error => {
          if (settled) {
            return;
          }
          settled = true;
          callback(error);
        };

        try {
          const result = target(record, done);
          if (result && typeof result.then === 'function') {
            Promise.resolve(result).then(() => done(), done);
          } else if (target.length < 2) {
            done();
          }
        } catch (error) {
          done(error);
        }
      }
    };
  }

  if (target && typeof target.log === 'function') {
    return {
      target,
      write(record, callback) {
        try {
          target.log(record, callback);
        } catch (error) {
          callback(error);
        }
      }
    };
  }

  if (target && typeof target.write === 'function') {
    return {
      target,
      write(record, callback) {
        try {
          if (target._writableState && target._writableState.objectMode) {
            target.write(record, callback);
            return;
          }
          target.write(`${record[MESSAGE] || record.message || ''}\n`, callback);
        } catch (error) {
          callback(error);
        }
      }
    };
  }

  throw new Error(
    `DedupeTransport target[${index}] must be a function, Winston transport, or Writable stream`
  );
}

/**
 * Normalizes the alert destination. An alert function receives
 * `(alertInfo, context)` and may be synchronous or return a Promise.
 * @param {*} alert Alert function, Winston transport, or Writable stream.
 * @returns {Object|null} Normalized alert sink.
 */
function createAlertSink(alert) {
  if (!alert) {
    return null;
  }

  if (typeof alert === 'function') {
    return { kind: 'function', fn: alert, target: null };
  }

  return { kind: 'sink', sink: createTargetSink(alert, 'alert'), target: alert };
}

/**
 * Winston transport that protects downstream storage from repeated error
 * floods while preserving every non-deduplicated log and every new signature.
 * @type {DedupeTransport}
 * @extends {TransportStream}
 */
class DedupeTransport extends TransportStream {
  /**
   * @param {Object} options Transport options.
   * @param {*|Array<*>} [options.target] One persistence destination.
   * @param {Array<*>} [options.targets] Persistence destinations for accepted
   * first records and aggregate summaries.
   * @param {*} [options.alert] Function, transport, or stream for immediate
   * new-signature alerts.
   * @param {*} [options.alertTransport] Alias for `options.alert`.
   * @param {string[]} [options.dedupeLevels=['error']] Levels eligible for
   * deduplication. All other levels always pass through unchanged.
   * @param {Function} [options.shouldDedupe] Predicate `(info) => boolean`.
   * When provided it overrides `dedupeLevels`.
   * @param {Function} [options.keyGenerator] `(info) => string` signature key.
   * @param {number} [options.windowMs=5000] Idle time after which a repeated
   * signature starts a new episode and may alert again.
   * @param {number} [options.reportIntervalMs=1000] Maximum interval between
   * active count summaries. Set to `0` to disable timer reports.
   * @param {number} [options.maxGroups=10000] Maximum active signature groups.
   * Oldest groups are force-flushed and reset under pressure; first/new logs
   * are never dropped.
   * @param {string} [options.summaryLevel='warn'] Level used for count lines.
   * @param {string} [options.alertLevel] Level used for alert records.
   * Defaults to the original error level.
   * @param {boolean} [options.includeStack=true] Include the first stack in
   * summary records.
   * @param {boolean} [options.startTimer=true] Start the periodic reporter.
   * @param {Function} [options.clock] Injectable clock returning epoch ms.
   * @param {boolean} [options.requireTarget=true] Require a persistence target.
   */
  constructor(options = {}) {
    super(options);

    this.name = options.name || 'dedupe';

    const configuredTargets = getConfiguredTargets(options);

    this._targets = configuredTargets.map((target, index) =>
      createTargetSink(target, index)
    );

    if (this._targets.length === 0 && options.requireTarget !== false) {
      throw new Error(
        'DedupeTransport requires at least one target transport or writable stream'
      );
    }

    this._alert = createAlertSink(options.alert || options.alertTransport);
    this.dedupeLevels = Array.isArray(options.dedupeLevels)
      ? options.dedupeLevels.slice()
      : DEFAULT_DEDUPE_LEVELS.slice();
    this.shouldDedupe = options.shouldDedupe;
    this.keyGenerator = options.keyGenerator || defaultKeyGenerator;
    this.windowMs = toPositiveNumber(options.windowMs, DEFAULT_WINDOW_MS);
    this.reportIntervalMs = toNonNegativeNumber(
      options.reportIntervalMs,
      DEFAULT_REPORT_INTERVAL_MS
    );
    this.maxGroups = Math.floor(
      toPositiveNumber(options.maxGroups, DEFAULT_MAX_GROUPS)
    );
    this.summaryLevel = options.summaryLevel || DEFAULT_SUMMARY_LEVEL;
    this.alertLevel = options.alertLevel;
    this.includeStack = options.includeStack !== false;
    this._clock = typeof options.clock === 'function' ? options.clock : Date.now;

    this._entries = new Map();
    this._groupId = 0;
    this._timer = null;
    this._shutdownPromise = null;
    this._stats = {
      received: 0,
      passed: 0,
      firstErrors: 0,
      duplicatesSuppressed: 0,
      summaries: 0,
      alerts: 0,
      alertErrors: 0
    };

    this._handleSinkError = this._handleSinkError.bind(this);
    const attachSinkEvents = sink => {
      if (sink.target && typeof sink.target.on === 'function') {
        sink.target.on('error', this._handleSinkError);
        sink.target.on('warn', this._handleSinkError);
      }
    };
    this._targets.forEach(attachSinkEvents);
    if (this._alert && this._alert.target) {
      attachSinkEvents(this._alert);
    }

    if (options.startTimer !== false && this.reportIntervalMs > 0) {
      this._startTimer();
    }
  }

  /**
   * Returns a snapshot of the transport's counters.
   * @returns {Object} Counters and active group count.
   */
  getStats() {
    return Object.assign({}, this._stats, {
      activeGroups: this._entries.size,
      maxGroups: this.maxGroups
    });
  }

  /**
   * Forces count summaries for groups that have not yet been reported. The
   * groups remain active so a later flood continues the same episode.
   * @param {Function} [callback] Optional `(error, stats)` callback.
   * @returns {Promise<Object>} Resolves with `getStats()`.
   */
  flush(callback) {
    const promise = new Promise(resolve => {
      const records = [];
      const now = this._clock();

      this._entries.forEach(entry => {
        if (entry.suppressed <= entry.reportedSuppressed) {
          return;
        }

        records.push(
          this._buildSummaryRecord(entry, 'flushed', now, 'manual-flush')
        );
        entry.reportedSuppressed = entry.suppressed;
        entry.lastReportAt = now;
      });

      this._publishSummaries(records, () => resolve(this.getStats()));
    });

    if (typeof callback === 'function') {
      promise.then(
        stats => callback(null, stats),
        error => callback(error)
      );
    }

    return promise;
  }

  /**
   * Flushes all remaining counts, clears state, and ends owned downstream
   * destinations. This is also invoked by the Writable finalization path.
   * @param {Function} [callback] Optional completion callback.
   * @returns {Promise<void>} Resolves after downstream streams finish.
   */
  close(callback) {
    const promise = this._shutdown();
    if (typeof callback === 'function') {
      promise.then(() => callback(null), callback);
    }
    return promise;
  }

  /**
   * Core Winston logging method.
   * @param {Object} info Formatted Winston info object.
   * @param {Function} [callback] Writable completion callback.
   * @returns {undefined}
   */
  log(info, callback = () => {}) {
    if (this.silent) {
      callback();
      return;
    }

    this._stats.received += 1;

    let decision;
    try {
      decision = this._observe(info);
    } catch (error) {
      this.emit('warn', error);
      decision = { type: 'pass', info };
    }

    if (decision.type === 'duplicate') {
      this._stats.duplicatesSuppressed += 1;
      callback();
      return;
    }

    if (decision.type === 'pass') {
      this._stats.passed += 1;
      this._dispatchRecords([info], callback);
      return;
    }

    this._stats.firstErrors += 1;
    const context = this._buildContext(decision.entry, 'new-error');
    const alertRecord = this._buildAlertRecord(info, decision.entry, context);

    this._sendAlert(alertRecord, context);
    this._dispatchRecords([info], callback);
  }

  /**
   * Writable finalization waits for aggregate counts and downstream flushes.
   * @param {Function} callback Writable final callback.
   * @returns {undefined}
   * @private
   */
  _final(callback) {
    this._shutdown().then(
      () => callback(),
      error => callback(error)
    );
  }

  _startTimer() {
    this._timer = setInterval(() => {
      try {
        this.tick();
      } catch (error) {
        this.emit('warn', error);
      }
    }, this.reportIntervalMs);

    if (typeof this._timer.unref === 'function') {
      this._timer.unref();
    }
  }

  /**
   * Reports due active summaries and closes idle episodes. Can be called
   * directly by tests or custom schedulers.
   * @param {number} [now] Epoch milliseconds.
   * @returns {undefined}
   */
  tick(now = this._clock()) {
    Array.from(this._entries.keys()).forEach(key => {
      const entry = this._entries.get(key);
      if (!entry) {
        return;
      }

      if (now - entry.lastAt >= this.windowMs) {
        this._closeEntry(key, entry, now, 'idle-timeout');
        return;
      }

      const hasNewCounts = entry.suppressed > entry.reportedSuppressed;
      const reportDue =
        this.reportIntervalMs > 0 &&
        now - entry.lastReportAt >= this.reportIntervalMs;

      if (reportDue && hasNewCounts) {
        const sinceLastReport = entry.suppressed - entry.reportedSuppressed;
        const record = this._buildSummaryRecord(
          entry,
          'active',
          now,
          'interval',
          sinceLastReport
        );
        entry.reportedSuppressed = entry.suppressed;
        entry.lastReportAt = now;
        this._emitSummary(record);
      }
    });
  }

  _observe(info, now = this._clock()) {
    if (!this._isDedupeable(info)) {
      return { type: 'pass', info };
    }

    const key = this.keyGenerator(info);
    let entry = this._entries.get(key);

    if (entry && now - entry.lastAt >= this.windowMs) {
      this._closeEntry(key, entry, now, 'idle-timeout');
      entry = null;
    }

    if (!entry) {
      if (this._entries.size >= this.maxGroups) {
        this._evictOldestGroup(now);
      }

      entry = this._createEntry(key, info, getLevel(info), now);
      this._entries.set(key, entry);
      return { type: 'first', info, entry };
    }

    entry.count += 1;
    entry.suppressed += 1;
    entry.lastAt = now;
    return { type: 'duplicate', entry };
  }

  _isDedupeable(info) {
    if (info && info.dedupe === false) {
      return false;
    }
    if (typeof this.shouldDedupe === 'function') {
      return this.shouldDedupe(info) === true;
    }
    return this.dedupeLevels.indexOf(getLevel(info)) !== -1;
  }

  _createEntry(key, info, level, now) {
    const error = findError(info);
    let message = info.message;
    if (message !== null && typeof message === 'object') {
      message = stringifyValue(message);
    }

    this._groupId += 1;
    return {
      id: this._groupId,
      key,
      level,
      name: info.name || (error && error.name) || 'Error',
      message:
        message === null || typeof message === 'undefined'
          ? ''
          : String(message),
      stack: info.stack || (error && error.stack) || '',
      firstAt: now,
      lastAt: now,
      lastReportAt: now,
      count: 1,
      suppressed: 0,
      reportedSuppressed: 0
    };
  }

  _evictOldestGroup(now) {
    let oldestKey = null;
    let oldestEntry = null;

    this._entries.forEach((entry, key) => {
      if (!oldestEntry || entry.lastAt < oldestEntry.lastAt) {
        oldestKey = key;
        oldestEntry = entry;
      }
    });

    if (oldestKey !== null) {
      this._closeEntry(oldestKey, oldestEntry, now, 'max-groups');
    }
  }

  _closeEntry(key, entry, now, reason) {
    this._entries.delete(key);
    if (entry.suppressed > 0) {
      const record = this._buildSummaryRecord(
        entry,
        'closed',
        now,
        reason,
        entry.suppressed - entry.reportedSuppressed
      );
      this._emitSummary(record);
    }
  }

  _buildContext(entry, event, extra = {}) {
    return Object.assign(
      {
        event,
        groupId: entry.id,
        key: entry.key,
        level: entry.level,
        errorName: entry.name,
        message: entry.message,
        firstSeenAt: new Date(entry.firstAt).toISOString(),
        lastSeenAt: new Date(entry.lastAt).toISOString(),
        windowMs: this.windowMs,
        count: entry.count,
        duplicateCount: entry.suppressed
      },
      extra
    );
  }

  _buildAlertRecord(info, entry, context) {
    const alertLevel = this.alertLevel || entry.level || 'error';
    const record = Object.assign({}, info, {
      level: alertLevel,
      timestamp: info.timestamp || new Date(entry.firstAt).toISOString(),
      stack: entry.stack || info.stack || '',
      message: `[log-dedupe] New ${entry.name} signature: ${entry.message}`,
      dedupe: context
    });

    record[LEVEL] = alertLevel;
    record[MESSAGE] = stringifyValue(record);
    return record;
  }

  _buildSummaryRecord(entry, status, now, reason, sinceLastReport) {
    const context = this._buildContext(entry, 'dedupe-summary', {
      status,
      reason,
      observedAt: new Date(now).toISOString(),
      reportIntervalMs: this.reportIntervalMs,
      sinceLastReport:
        typeof sinceLastReport === 'number'
          ? sinceLastReport
          : entry.suppressed - entry.reportedSuppressed
    });

    const record = {
      level: this.summaryLevel,
      timestamp: new Date(now).toISOString(),
      message:
        `[log-dedupe] ${entry.suppressed} repeated ${entry.level} log(s) ` +
        `aggregated for ${entry.name}: ${entry.message}`,
      dedupe: context
    };

    if (this.includeStack && entry.stack) {
      record.stack = entry.stack;
    }

    record[LEVEL] = record.level;
    record[MESSAGE] = stringifyValue(record);
    return record;
  }

  _sendAlert(record, context) {
    this._stats.alerts += 1;
    this.emit('alert', record, context);

    if (!this._alert) {
      return;
    }

    if (this._alert.kind === 'function') {
      let result;
      try {
        result = this._alert.fn(record, context);
      } catch (error) {
        this._handleAlertError(error);
        return;
      }

      if (result && typeof result.then === 'function') {
        Promise.resolve(result).catch(error => this._handleAlertError(error));
      }
      return;
    }

    this._alert.sink.write(record, error => {
      if (error) {
        this._handleAlertError(error);
      }
    });
  }

  _emitSummary(record) {
    this._publishSummaries([record], () => {});
  }

  _publishSummaries(records, callback) {
    records.forEach(record => {
      this._stats.summaries += 1;
      this.emit('summary', record);
    });
    this._dispatchRecords(records, callback);
  }

  _handleSinkError(error) {
    this.emit('warn', error);
  }

  _handleAlertError(error) {
    this._stats.alertErrors += 1;
    this.emit('warn', error);
  }

  _dispatchRecords(records, callback) {
    const list = Array.isArray(records) ? records : [records];
    const operations = [];

    list.forEach(record => {
      this._targets.forEach(sink => {
        operations.push({ record, sink });
      });
    });

    if (operations.length === 0) {
      callback();
      return;
    }

    let pending = operations.length;
    let firstError = null;
    let completed = false;

    const finish = error => {
      if (error && !firstError) {
        firstError = error;
      }
      pending -= 1;
      if (pending === 0 && !completed) {
        completed = true;
        callback(firstError);
      }
    };

    operations.forEach(operation => {
      let operationFinished = false;
      const done = error => {
        if (operationFinished) {
          return;
        }
        operationFinished = true;
        finish(error);
      };

      try {
        operation.sink.write(operation.record, done);
      } catch (error) {
        done(error);
      }
    });
  }

  _flushAllForShutdown(callback) {
    const records = [];
    const now = this._clock();

    this._entries.forEach(entry => {
      if (entry.suppressed > 0) {
        records.push(
          this._buildSummaryRecord(entry, 'closed', now, 'shutdown')
        );
      }
    });

    this._entries.clear();
    this._publishSummaries(records, callback);
  }

  _endTargets(callback) {
    if (this._targets.length === 0) {
      setImmediate(callback);
      return;
    }

    let pending = this._targets.length;
    let completed = false;
    const done = () => {
      pending -= 1;
      if (pending === 0 && !completed) {
        completed = true;
        callback();
      }
    };

    this._targets.forEach(sink => {
      const target = sink.target;
      if (!target || typeof target.end !== 'function' || target.writableEnded || target.writableFinished) {
        setImmediate(done);
        return;
      }

      let endFinished = false;
      const endDone = () => {
        if (endFinished) {
          return;
        }
        endFinished = true;
        done();
      };

      try {
        target.end(endDone);
      } catch (error) {
        this.emit('warn', error);
        endDone();
      }
    });
  }

  _shutdown() {
    if (this._shutdownPromise) {
      return this._shutdownPromise;
    }

    if (this._timer) {
      clearInterval(this._timer);
      this._timer = null;
    }

    this._shutdownPromise = new Promise(resolve => {
      this._flushAllForShutdown(() => {
        this._endTargets(() => resolve());
      });
    });

    return this._shutdownPromise;
  }
}

module.exports = DedupeTransport;
module.exports.DedupeTransport = DedupeTransport;
module.exports.defaultKeyGenerator = defaultKeyGenerator;
