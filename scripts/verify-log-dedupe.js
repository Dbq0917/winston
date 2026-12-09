#!/usr/bin/env node

'use strict';

/* eslint-disable no-sync, no-console, no-process-exit, complexity, max-statements */

const fs = require('fs');
const path = require('path');
const { performance } = require('perf_hooks');
const winston = require('../lib/winston');

const repoRoot = path.join(__dirname, '..');

function parseArguments(argv) {
  const options = {
    repeatedCount: 100000,
    normalCount: 500,
    newErrorCount: 10,
    targetLineLimit: 1000,
    hardLineLimit: 2000
  };

  argv.slice(2).forEach(argument => {
    const match = /^--([a-zA-Z]+)=(.+)$/.exec(argument);
    if (!match || !(match[1] in options)) {
      return;
    }
    const value = Number(match[2]);
    if (Number.isFinite(value)) {
      options[match[1]] = value;
    }
  });

  return options;
}

function createRepeatedError() {
  const error = new Error(
    'Payment gateway connect timeout: upstream 10.0.4.18:8443'
  );
  error.stack = [
    'Error: Payment gateway connect timeout: upstream 10.0.4.18:8443',
    '    at PaymentClient.request (/srv/payment/client.js:184:17)',
    '    at async OrderService.pay (/srv/order/service.js:72:11)',
    '    at async Server.<anonymous> (/srv/api/router.js:31:9)'
  ].join('\n');
  return error;
}

function createUniqueError(index) {
  const error = new Error(
    `Unseen downstream failure signature ${index}: route /checkout/${index}`
  );
  error.stack = [
    `Error: Unseen downstream failure signature ${index}: route /checkout/${index}`,
    `    at uniqueHandler${index} (/srv/unique/handler-${index}.js:${12 + index}:3)`,
    '    at async Router.dispatch (/srv/api/router.js:58:7)',
    '    at async Server.<anonymous> (/srv/api/router.js:31:9)'
  ].join('\n');
  return error;
}

function waitForLoggerFinish(logger, timeoutMs) {
  return new Promise((resolve, reject) => {
    const timer = setTimeout(() => {
      reject(new Error(`Timed out after ${timeoutMs}ms waiting for logger finish`));
    }, timeoutMs);

    logger.once('error', error => {
      clearTimeout(timer);
      reject(error);
    });
    logger.once('finish', () => {
      clearTimeout(timer);
      resolve();
    });
    logger.end();
  });
}

function countLines(filePath) {
  const contents = fs.readFileSync(filePath, 'utf8');
  return contents.split('\n').filter(line => line.trim().length > 0);
}

async function main() {
  const options = parseArguments(process.argv);
  const startedAt = performance.now();
  const runDirectory = path.join(
    repoRoot,
    'artifacts',
    'dedupe-runs',
    `${new Date().toISOString().replace(/[:.]/g, '-')}-${process.pid}`
  );
  fs.mkdirSync(runDirectory, { recursive: true });

  const logFile = path.join(runDirectory, 'app.log');
  const resultFile = path.join(runDirectory, 'verification.json');
  const latestResultFile = path.join(
    repoRoot,
    'artifacts',
    'dedupe-verification.json'
  );

  const alerts = [];
  const dedupe = new winston.transports.Dedupe({
    target: new winston.transports.File({ filename: logFile, eol: '\n' }),
    alert: (record, context) => {
      alerts.push({
        atMs: Number((performance.now() - startedAt).toFixed(3)),
        level: record.level,
        event: context.event,
        signatureMessage: context.message,
        duplicateCount: context.duplicateCount,
        keyLength: context.key.length
      });
    },
    windowMs: 60000,
    reportIntervalMs: 0,
    maxGroups: Math.max(100000, options.newErrorCount + 1)
  });

  const logger = winston.createLogger({
    format: winston.format.combine(
      winston.format.errors({ stack: true }),
      winston.format.timestamp(),
      winston.format.json()
    ),
    transports: [dedupe]
  });

  const repeatedMessage = createRepeatedError().message;
  const uniqueMessages = Array.from(
    { length: options.newErrorCount },
    (_, index) => createUniqueError(index).message
  );
  const normalBefore = Math.floor(options.normalCount / 2);
  const normalAfter = options.normalCount - normalBefore;
  const newBefore = Math.min(2, options.newErrorCount);

  for (let index = 0; index < newBefore; index += 1) {
    logger.error(createUniqueError(index));
  }
  for (let index = 0; index < normalBefore; index += 1) {
    logger.info(`business order ${index} processed`, {
      orderId: index,
      traceId: `trace-before-${index}`
    });
  }

  const floodStartedAt = performance.now();
  for (let index = 0; index < options.repeatedCount; index += 1) {
    logger.error(createRepeatedError());
  }
  const floodEnqueueMs = performance.now() - floodStartedAt;

  for (let index = newBefore; index < options.newErrorCount; index += 1) {
    logger.error(createUniqueError(index));
  }
  for (let index = 0; index < normalAfter; index += 1) {
    const orderId = normalBefore + index;
    logger.info(`business order ${orderId} processed`, {
      orderId,
      traceId: `trace-after-${orderId}`
    });
  }

  await waitForLoggerFinish(logger, 30000);
  const totalElapsedMs = performance.now() - startedAt;

  const lines = countLines(logFile);
  const records = [];
  const parseErrors = [];
  lines.forEach((line, index) => {
    try {
      records.push(JSON.parse(line));
    } catch (error) {
      parseErrors.push({ line: index + 1, error: error.message });
    }
  });

  const stats = dedupe.getStats();
  const normalRecords = records.filter(record =>
    String(record.message).startsWith('business order ')
  );
  const repeatedFirstRecords = records.filter(
    record => record.message === repeatedMessage
  );
  const summaries = records.filter(
    record => record.dedupe && record.dedupe.event === 'dedupe-summary'
  );
  const repeatedSummary = summaries.find(
    record => record.dedupe && record.dedupe.message === repeatedMessage
  );
  const repeatedAlerts = alerts.filter(
    alert => alert.signatureMessage === repeatedMessage
  );
  const uniqueAlerts = alerts.filter(alert =>
    uniqueMessages.includes(alert.signatureMessage)
  );
  const missingUniqueErrors = uniqueMessages.filter(
    message => !records.some(record => record.message === message)
  );

  const totalInput =
    options.repeatedCount + options.normalCount + options.newErrorCount;
  const expectedLines =
    options.normalCount + options.newErrorCount + 2;
  const checks = [];
  const check = (name, pass, details = {}) => {
    checks.push({ name, pass: Boolean(pass), details });
  };

  check('all input records reached DedupeTransport', stats.received === totalInput, {
    received: stats.received,
    expected: totalInput
  });
  check(
    'all normal business logs were persisted',
    normalRecords.length === options.normalCount,
    { actual: normalRecords.length, expected: options.normalCount }
  );
  check(
    'all new unique errors were persisted',
    missingUniqueErrors.length === 0,
    { missing: missingUniqueErrors }
  );
  check(
    'each new unique error triggered one alert',
    uniqueAlerts.length === options.newErrorCount,
    { actual: uniqueAlerts.length, expected: options.newErrorCount }
  );
  check(
    'repeated error kept exactly one first line',
    repeatedFirstRecords.length === 1,
    { actual: repeatedFirstRecords.length }
  );
  check(
    'repeated error triggered exactly one first alert',
    repeatedAlerts.length === 1 && repeatedAlerts[0].duplicateCount === 0,
    { actual: repeatedAlerts.length, alerts: repeatedAlerts }
  );
  check(
    'suppressed duplicate count was recovered in summary',
    Boolean(repeatedSummary) &&
      repeatedSummary.dedupe.count === options.repeatedCount &&
      repeatedSummary.dedupe.duplicateCount === options.repeatedCount - 1,
    {
      summary: repeatedSummary ? repeatedSummary.dedupe : null,
      expectedDuplicateCount: options.repeatedCount - 1
    }
  );
  check('no non-JSON log lines', parseErrors.length === 0, { parseErrors });
  check(
    'persisted line count matches lossless aggregation formula',
    lines.length === expectedLines,
    { actual: lines.length, expected: expectedLines }
  );
  check(
    'persisted lines are within the preferred 1000-line target',
    lines.length <= options.targetLineLimit,
    { actual: lines.length, limit: options.targetLineLimit }
  );
  check(
    'persisted lines are within the hard 2000-line safety limit',
    lines.length <= options.hardLineLimit,
    { actual: lines.length, limit: options.hardLineLimit }
  );
  check(
    'zero new-error misses',
    stats.firstErrors === options.newErrorCount + 1 &&
      stats.alerts === options.newErrorCount + 1 &&
      missingUniqueErrors.length === 0,
    stats
  );

  const passed = checks.every(item => item.pass);
  const result = {
    generatedAt: new Date().toISOString(),
    passed,
    options,
    paths: { runDirectory, logFile, resultFile, latestResultFile },
    metrics: {
      totalInput,
      repeatedCount: options.repeatedCount,
      normalCount: options.normalCount,
      newErrorCount: options.newErrorCount,
      persistedLines: lines.length,
      logBytes: fs.statSync(logFile).size,
      floodEnqueueMs: Number(floodEnqueueMs.toFixed(3)),
      floodEnqueueLinesPerSecond: Math.round(
        (options.repeatedCount / floodEnqueueMs) * 1000
      ),
      totalElapsedMs: Number(totalElapsedMs.toFixed(3)),
      totalInputPerSecond: Math.round((totalInput / totalElapsedMs) * 1000),
      firstAlertAtMs: alerts.length ? alerts[0].atMs : null,
      repeatedAlertAtMs: repeatedAlerts.length ? repeatedAlerts[0].atMs : null,
      stats
    },
    alerts: {
      count: alerts.length,
      repeated: repeatedAlerts,
      uniqueCount: uniqueAlerts.length
    },
    checks
  };

  fs.writeFileSync(resultFile, `${JSON.stringify(result, null, 2)}\n`);
  fs.writeFileSync(latestResultFile, `${JSON.stringify(result, null, 2)}\n`);

  console.log('Log dedupe flood verification');
  console.log('---------------------------');
  console.log(`Input: ${totalInput} logs (${options.repeatedCount} identical errors)`);
  console.log(`Persisted lines: ${lines.length} (target <= ${options.targetLineLimit}, hard <= ${options.hardLineLimit})`);
  console.log(`Repeated summary: ${repeatedSummary ? repeatedSummary.dedupe.duplicateCount : 'MISSING'} suppressed duplicates`);
  console.log(`Alerts: ${alerts.length} (${options.newErrorCount} unique + 1 repeated signature)`);
  console.log(`Flood enqueue rate: ${result.metrics.floodEnqueueLinesPerSecond.toLocaleString()} lines/s`);
  console.log(`End-to-end rate: ${result.metrics.totalInputPerSecond.toLocaleString()} logs/s`);
  console.log(`Log file: ${logFile}`);
  console.log(`Result: ${latestResultFile}`);

  checks.forEach(item => {
    console.log(`${item.pass ? 'PASS' : 'FAIL'}  ${item.name}`);
  });

  if (!passed) {
    console.error('\nVerification failed. See result JSON for details.');
    process.exitCode = 1;
  }
}

main().catch(error => {
  console.error(error);
  process.exit(1);
});
