'use strict';

/* eslint-disable no-sync, callback-return */

const fs = require('fs');
const os = require('os');
const path = require('path');
const { EventEmitter } = require('events');
const { rimraf } = require('rimraf');
const assume = require('assume');
const { LEVEL, MESSAGE, SPLAT } = require('triple-beam');
const winston = require('../../../../lib/winston');

const DedupeTransport = winston.transports.Dedupe;

class MockSink extends EventEmitter {
  constructor() {
    super();
    this.records = [];
    this.ended = false;
  }

  log(info, callback) {
    this.records.push(info);
    if (typeof callback === 'function') {
      callback();
    }
  }

  end(callback) {
    this.ended = true;
    if (typeof callback === 'function') {
      callback();
    }
    return this;
  }
}

function makeErrorInfo(overrides = {}) {
  const info = Object.assign(
    {
      level: 'error',
      [LEVEL]: 'error',
      message: 'Payment gateway timeout',
      stack:
        'Error: Payment gateway timeout\n' +
        '    at paymentClient (/app/payment.js:42:11)\n' +
        '    at processTicksAndRejections (node:internal/process/task_queues:96:5)'
    },
    overrides
  );

  if (!info[MESSAGE]) {
    info[MESSAGE] = JSON.stringify(info);
  }
  return info;
}

function createDedupe(options = {}) {
  const target = new MockSink();
  const alerts = [];
  const dedupe = new DedupeTransport(
    Object.assign(
      {
        targets: [target],
        alert: (record, context) => alerts.push({ record, context }),
        reportIntervalMs: 0
      },
      options
    )
  );

  return { dedupe, target, alerts };
}

describe('DedupeTransport', function () {
  jest.setTimeout(20000);

  it('requires a persistence target', function () {
    assume(() => new DedupeTransport({ reportIntervalMs: 0 })).throws(
      /at least one target/
    );
  });

  it('keeps the first error, counts repeats, and flushes the count', async function () {
    const { dedupe, target, alerts } = createDedupe();

    dedupe.log(makeErrorInfo());
    for (let index = 0; index < 99; index += 1) {
      dedupe.log(makeErrorInfo());
    }

    assume(target.records).length(1);
    assume(alerts).length(1);
    assume(dedupe.getStats().duplicatesSuppressed).equals(99);
    assume(dedupe.getStats().firstErrors).equals(1);

    const stats = await dedupe.flush();
    assume(stats.summaries).equals(1);
    assume(target.records).length(2);

    const summary = target.records[1];
    assume(summary.level).equals('warn');
    assume(summary.dedupe.status).equals('flushed');
    assume(summary.dedupe.count).equals(100);
    assume(summary.dedupe.duplicateCount).equals(99);
    assume(JSON.parse(summary[MESSAGE]).dedupe.duplicateCount).equals(99);

    await dedupe.close();
    assume(target.records).length(3);
    assume(target.records[2].dedupe.status).equals('closed');
    assume(target.records[2].dedupe.duplicateCount).equals(99);
  });

  it('emits one closed summary after a short flood ends', async function () {
    const { dedupe, target } = createDedupe();

    dedupe.log(makeErrorInfo());
    for (let index = 0; index < 10; index += 1) {
      dedupe.log(makeErrorInfo());
    }

    await dedupe.close();

    assume(target.records).length(2);
    assume(target.records[0].message).equals('Payment gateway timeout');
    assume(target.records[1].dedupe.status).equals('closed');
    assume(target.records[1].dedupe.count).equals(11);
    assume(target.records[1].dedupe.duplicateCount).equals(10);
  });

  it('passes every identical non-error business log through unchanged', async function () {
    const { dedupe, target, alerts } = createDedupe();

    for (let index = 0; index < 20; index += 1) {
      const info = {
        level: 'info',
        [LEVEL]: 'info',
        message: `business order ${index}`,
        orderId: index
      };
      info[MESSAGE] = JSON.stringify(info);
      dedupe.log(info);
    }

    assume(target.records).length(20);
    assume(alerts).length(0);
    assume(dedupe.getStats().passed).equals(20);

    await dedupe.close();
    assume(target.records).length(20);
  });

  it('forwards and alerts every distinct new error exactly once per episode', async function () {
    const { dedupe, target, alerts } = createDedupe();

    for (let index = 0; index < 5; index += 1) {
      dedupe.log(
        makeErrorInfo({
          message: `unique failure ${index}`,
          stack: `Error: unique failure ${index}\n    at unique-${index}.js:1:1`
        })
      );
    }

    assume(target.records).length(5);
    assume(alerts).length(5);
    assume(new Set(alerts.map(item => item.context.key)).size).equals(5);
    assume(
      alerts.every(item => item.record.dedupe.event === 'new-error')
    ).is.true();

    await dedupe.close();
    assume(target.records).length(5);
  });

  it('starts a new episode and alerts again after the idle window', async function () {
    let now = 1000;
    const { dedupe, target, alerts } = createDedupe({
      clock: () => now,
      windowMs: 100,
      reportIntervalMs: 0,
      startTimer: false
    });

    dedupe.log(makeErrorInfo());
    dedupe.log(makeErrorInfo());
    dedupe.log(makeErrorInfo());

    now += 101;
    dedupe.log(makeErrorInfo());
    dedupe.log(makeErrorInfo());

    await dedupe.close();

    assume(alerts).length(2);
    assume(target.records).length(4);
    assume(target.records[1].dedupe.status).equals('closed');
    assume(target.records[1].dedupe.duplicateCount).equals(2);
    assume(target.records[3].dedupe.status).equals('closed');
    assume(target.records[3].dedupe.duplicateCount).equals(1);
  });

  it('reports cumulative and interval counts from ticks', function () {
    let now = 0;
    const { dedupe, target } = createDedupe({
      clock: () => now,
      windowMs: 10000,
      reportIntervalMs: 1000,
      startTimer: false
    });

    dedupe.log(makeErrorInfo());
    for (let index = 0; index < 5; index += 1) {
      dedupe.log(makeErrorInfo());
    }

    dedupe.tick(1000);
    assume(target.records[1].dedupe.status).equals('active');
    assume(target.records[1].dedupe.duplicateCount).equals(5);
    assume(target.records[1].dedupe.sinceLastReport).equals(5);

    now = 1500;
    for (let index = 0; index < 3; index += 1) {
      dedupe.log(makeErrorInfo());
    }

    dedupe.tick(2000);
    assume(target.records[2].dedupe.duplicateCount).equals(8);
    assume(target.records[2].dedupe.sinceLastReport).equals(3);

    dedupe.tick(2500);
    assume(target.records).length(3);

    now = 12000;
    dedupe.tick(12000);
    assume(target.records).length(4);
    assume(target.records[3].dedupe.status).equals('closed');
    assume(target.records[3].dedupe.duplicateCount).equals(8);
  });

  it('uses a custom key generator and supports an alert transport plus event', async function () {
    const target = new MockSink();
    const alertTransport = new MockSink();
    const dedupe = new DedupeTransport({
      targets: [target],
      alert: alertTransport,
      reportIntervalMs: 0,
      keyGenerator: info => info.code
    });

    const alertEvents = [];
    dedupe.on('alert', (record, context) => alertEvents.push({ record, context }));

    dedupe.log({
      level: 'error',
      [LEVEL]: 'error',
      message: 'auth failed',
      code: 'E_AUTH',
      requestId: 'request-1'
    });
    dedupe.log({
      level: 'error',
      [LEVEL]: 'error',
      message: 'auth failed',
      code: 'E_AUTH',
      requestId: 'request-2'
    });

    assume(target.records).length(1);
    assume(alertTransport.records).length(1);
    assume(alertEvents).length(1);
    assume(alertEvents[0].context.key).equals('E_AUTH');
    assume(JSON.parse(alertTransport.records[0][MESSAGE]).dedupe.event).equals(
      'new-error'
    );

    await dedupe.close();
  });

  it('bypasses aggregation when an entry explicitly sets dedupe: false', async function () {
    const { dedupe, target, alerts } = createDedupe();

    for (let index = 0; index < 5; index += 1) {
      dedupe.log(makeErrorInfo({ dedupe: false }));
    }

    assume(target.records).length(5);
    assume(alerts).length(0);
    assume(dedupe.getStats().passed).equals(5);

    await dedupe.close();
    assume(target.records).length(5);
  });

  it('extracts an Error supplied through Winston splat metadata', function () {
    const { dedupe, target } = createDedupe();
    const error = new Error('splat failure');
    error.stack = 'Error: splat failure\n    at splat.js:1:1';
    const info = {
      level: 'error',
      [LEVEL]: 'error',
      message: 'request failed',
      [SPLAT]: [error],
      [MESSAGE]: '{}'
    };

    dedupe.log(info);
    dedupe.log(info);

    assume(target.records).length(1);
    assume(dedupe.getStats().duplicatesSuppressed).equals(1);
  });

  it('forwards downstream sink warnings and alert delivery failures', async function () {
    const { dedupe, target } = createDedupe();
    const warnings = [];
    dedupe.on('warn', error => warnings.push(error));

    target.emit('warn', new Error('sink warning'));
    target.emit('error', new Error('sink error'));

    assume(warnings).length(2);
    await dedupe.close();

    const failingAlert = new DedupeTransport({
      targets: [new MockSink()],
      alert: async () => {
        throw new Error('alert channel unavailable');
      },
      reportIntervalMs: 0
    });

    failingAlert.log(makeErrorInfo());
    await new Promise(resolve => setImmediate(resolve));

    assume(failingAlert.getStats().alertErrors).equals(1);
    await failingAlert.close();
  });

  it('integrates with Winston File and preserves every business log', async function () {
    const directory = fs.mkdtempSync(
      path.join(os.tmpdir(), 'winston-dedupe-')
    );
    const filename = path.join(directory, 'dedupe.log');
    const alerts = [];

    try {
      const dedupe = new DedupeTransport({
        target: new winston.transports.File({ filename, eol: '\n' }),
        alert: record => alerts.push(record),
        windowMs: 60000,
        reportIntervalMs: 0
      });
      const logger = winston.createLogger({
        format: winston.format.combine(
          winston.format.errors({ stack: true }),
          winston.format.timestamp(),
          winston.format.json()
        ),
        transports: [dedupe]
      });

      const repeatedError = new Error('Downstream payment timeout');
      repeatedError.stack = [
        'Error: Downstream payment timeout',
        '    at paymentClient (/app/payment.js:42:11)',
        '    at processTicksAndRejections (node:internal/process/task_queues:96:5)'
      ].join('\n');

      for (let index = 0; index < 500; index += 1) {
        logger.error(repeatedError);
      }
      for (let index = 0; index < 200; index += 1) {
        logger.info(`business order ${index}`, { orderId: index });
      }
      for (let index = 0; index < 5; index += 1) {
        logger.error(new Error(`unique failure ${index}`));
      }

      await new Promise(resolve => {
        logger.once('finish', resolve);
        logger.end();
      });

      const lines = fs
        .readFileSync(filename, 'utf8')
        .split('\n')
        .filter(line => line.length > 0);
      const records = lines.map(line => JSON.parse(line));

      assume(lines.length).equals(207);
      assume(
        records.filter(record =>
          String(record.message).startsWith('business order ')
        ).length
      ).equals(200);
      assume(
        records.filter(record => record.message === 'Downstream payment timeout')
          .length
      ).equals(1);

      const summary = records.find(
        record => record.dedupe && record.dedupe.event === 'dedupe-summary'
      );
      assume(summary).is.an('object');
      assume(summary.dedupe.count).equals(500);
      assume(summary.dedupe.duplicateCount).equals(499);

      for (let index = 0; index < 5; index += 1) {
        assume(
          records.some(record => record.message === `unique failure ${index}`)
        ).is.true();
      }

      assume(alerts.length).equals(6);
    } finally {
      await rimraf(directory);
    }
  });
});
