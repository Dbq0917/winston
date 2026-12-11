#!/usr/bin/env node

'use strict';

/* eslint-disable no-console, no-process-exit, complexity, max-statements */

const fs = require('fs');
const path = require('path');
const { spawn } = require('child_process');
const { performance } = require('perf_hooks');
const winston = require('../lib/winston');
const { MESSAGE } = require('triple-beam');

const REPO_ROOT = path.join(__dirname, '..');
const DEFAULT_COUNT = 500000;
const TIME_TARGET_MS = 350;
const TIME_HARD_LIMIT_MS = 400;
const MEMORY_LIMIT_MB = 120;
const BATCH_BYTES = 512 * 1024;
const DEFAULT_SERIALIZER = 'native';

function parseArgs(argv) {
  const options = {
    mode: 'all',
    dir: '',
    count: DEFAULT_COUNT,
    rounds: 3,
    batchBytes: BATCH_BYTES,
    serializer: DEFAULT_SERIALIZER
  };

  argv.slice(2).forEach(argument => {
    const match = /^--([a-zA-Z-]+)=(.*)$/.exec(argument);
    if (!match) {
      return;
    }
    const key = match[1].replace(/-([a-z])/g, (_, letter) => letter.toUpperCase());
    if (key === 'mode' || key === 'dir' || key === 'serializer') {
      options[key] = match[2];
    } else {
      const value = Number(match[2]);
      if (Number.isFinite(value)) {
        options[key] = value;
      }
    }
  });

  return options;
}

function createOrderError(orderId = 'A-9') {
  const error = new Error(`订单 ${orderId} 处理失败：库存不足，无法完成扣减`);
  error.name = 'OrderError';
  error.code = 'E9';
  error.orderId = orderId;
  return error;
}

function memoryMb() {
  return Number((process.memoryUsage().rss / 1024 / 1024).toFixed(1));
}

function waitForLoggerFinish(logger, timeoutMs = 30000) {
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

function readJsonLines(filePath) {
  const contents = fs.readFileSync(filePath, 'utf8');
  const lines = contents.split('\n').filter(line => line.trim().length > 0);
  const records = [];
  const parseErrors = [];

  lines.forEach((line, index) => {
    try {
      records.push(JSON.parse(line));
    } catch (error) {
      parseErrors.push({ line: index + 1, message: error.message });
    }
  });

  return { lines, records, parseErrors };
}

function spawnNode(args, options = {}) {
  return new Promise((resolve, reject) => {
    const child = spawn(process.execPath, args, {
      cwd: REPO_ROOT,
      env: process.env,
      stdio: ['ignore', 'pipe', 'pipe'],
      ...options
    });

    let stdout = '';
    let stderr = '';
    const timer = setTimeout(() => {
      child.kill('SIGKILL');
      reject(new Error(`Child timed out: ${args.join(' ')}`));
    }, options.timeoutMs || 60000);

    child.stdout.on('data', chunk => {
      stdout += chunk.toString();
    });
    child.stderr.on('data', chunk => {
      stderr += chunk.toString();
    });
    child.on('error', error => {
      clearTimeout(timer);
      reject(error);
    });
    child.on('exit', code => {
      clearTimeout(timer);
      resolve({ code, stdout, stderr });
    });
  });
}

async function runStressChild(options) {
  fs.mkdirSync(options.dir, { recursive: true });
  const file = path.join(options.dir, 'stress.log');
  const useWinstonSerializer = options.serializer === 'winston';
  const format = useWinstonSerializer ? winston.format.json() : null;
  const transport = new winston.transports.BatchedFile({
    filename: file,
    batchBytes: options.batchBytes
  });
  transport.on('error', error => {
    console.error(`STRESS_TRANSPORT_ERROR ${error.stack || error.message}`);
    process.exit(1);
  });

  if (global.gc) {
    global.gc();
  }

  const rssStartMb = memoryMb();
  const startedAt = performance.now();

  for (let index = 0; index < options.count; index += 1) {
    const record = {
      level: 'error',
      code: 'E9',
      orderId: `A-${index}`,
      message: `订单 A-${index} 处理失败：库存不足，无法完成扣减`
    };
    const message = useWinstonSerializer
      ? format.transform(record, format.options)[MESSAGE]
      : JSON.stringify(record);
    transport.log({ [MESSAGE]: message }, () => {});
  }

  const dispatchMs = Number((performance.now() - startedAt).toFixed(2));
  const rssAfterFloodMb = memoryMb();
  transport.close();

  if (global.gc) {
    global.gc();
  }
  const rssAfterCloseMb = memoryMb();
  const parsed = readJsonLines(file);
  const missingOrder = parsed.records.some((record, index) => record.orderId !== `A-${index}`);

  const result = {
    mode: 'stress',
    count: options.count,
    batchBytes: options.batchBytes,
    serializer: options.serializer,
    file,
    bytes: fs.statSync(file).size,
    lineCount: parsed.lines.length,
    parseErrorCount: parsed.parseErrors.length,
    parseErrors: parsed.parseErrors.slice(0, 5),
    missingOrder,
    dispatchMs,
    rssStartMb,
    rssAfterFloodMb,
    rssAfterCloseMb,
    timeTargetMet: dispatchMs <= TIME_TARGET_MS,
    timeHardLimitMet: dispatchMs <= TIME_HARD_LIMIT_MS,
    memoryLimitMet:
      rssAfterFloodMb <= MEMORY_LIMIT_MB && rssAfterCloseMb <= MEMORY_LIMIT_MB
  };

  fs.writeFileSync(path.join(options.dir, 'stress-result.json'), `${JSON.stringify(result, null, 2)}\n`);
  console.log(`STRESS_RESULT ${JSON.stringify(result)}`);

  if (result.lineCount !== options.count || result.parseErrorCount || result.missingOrder) {
    process.exitCode = 1;
  }
}

async function runCrashChild(options) {
  fs.mkdirSync(options.dir, { recursive: true });
  const exceptionFile = path.join(options.dir, 'exception.log');
  const logger = winston.createLogger({
    exceptionHandlers: [
      new winston.transports.File({
        filename: exceptionFile,
        eol: '\n'
      })
    ]
  });

  const safetyTimer = setTimeout(() => {
    console.error('CRASH_VERIFY_TIMEOUT');
    process.exit(2);
  }, 10000);
  safetyTimer.unref();

  setTimeout(() => {
    throw createOrderError();
  }, 50);
}

async function verifyMainError(runDirectory, checks) {
  const file = path.join(runDirectory, 'main.log');
  const logger = winston.createLogger({
    transports: [new winston.transports.File({ filename: file, eol: '\n' })]
  });
  const error = createOrderError();

  logger.error(error);
  await waitForLoggerFinish(logger);

  const parsed = readJsonLines(file);
  const record = parsed.records[0] || {};
  const stackText = String(record.stack || '');

  checks.push({
    name: 'main error message is persisted verbatim',
    pass: record.message === error.message,
    details: { actual: record.message, expected: error.message }
  });
  checks.push({
    name: 'main error stack travels with the record',
    pass: stackText.includes(error.message) && stackText.includes('at '),
    details: { stackPreview: stackText.slice(0, 300) }
  });
  checks.push({
    name: 'main error business fields are retained',
    pass: record.code === 'E9' && record.orderId === 'A-9',
    details: { code: record.code, orderId: record.orderId }
  });
  checks.push({
    name: 'main log contains one valid JSON line',
    pass: parsed.lines.length === 1 && parsed.parseErrors.length === 0,
    details: { lines: parsed.lines.length, parseErrors: parsed.parseErrors }
  });

  return { file, bytes: fs.statSync(file).size };
}

async function verifyCrash(runDirectory, checks) {
  const directory = path.join(runDirectory, 'crash');
  const result = await spawnNode([
    '--expose-gc',
    __filename,
    '--mode=crash',
    `--dir=${directory}`
  ], { timeoutMs: 15000 });

  checks.push({
    name: 'uncaught exception child exits non-zero',
    pass: result.code !== 0,
    details: { exitCode: result.code, stderrTail: result.stderr.slice(-800) }
  });

  const exceptionFile = path.join(directory, 'exception.log');
  let record = null;
  let parseError = null;
  try {
    const parsed = readJsonLines(exceptionFile);
    record = parsed.records[0] || null;
    parseError = parsed.parseErrors[0] || null;
  } catch (error) {
    parseError = { message: error.message };
  }

  const nestedError = record && record.error;
  checks.push({
    name: 'exception file contains parseable JSON',
    pass: Boolean(record) && !parseError,
    details: { exceptionFile, parseError }
  });
  checks.push({
    name: 'exception error field is a non-empty object',
    pass: Boolean(nestedError) && typeof nestedError === 'object' && Object.keys(nestedError).length > 0,
    details: { errorType: nestedError ? nestedError.constructor && nestedError.constructor.name : typeof nestedError, keys: nestedError ? Object.keys(nestedError) : [] }
  });
  checks.push({
    name: 'exception error keeps original message and stack',
    pass: Boolean(
      nestedError &&
      nestedError.message === createOrderError().message &&
      typeof nestedError.stack === 'string' &&
      nestedError.stack.includes('订单 A-9') &&
      nestedError.stack.includes('at ')
    ),
    details: nestedError ? { message: nestedError.message, stackPreview: String(nestedError.stack).slice(0, 400) } : null
  });
  checks.push({
    name: 'exception envelope keeps message and stack too',
    pass: Boolean(record && String(record.message || '').includes('uncaughtException:') && String(record.stack || '').includes('OrderError')),
    details: record ? { message: record.message, stackPreview: String(record.stack || '').slice(0, 400) } : null
  });

  return { exceptionFile, exitCode: result.code };
}

async function verifyStress(runDirectory, options, checks) {
  const rounds = [];
  for (let round = 1; round <= options.rounds; round += 1) {
    const directory = path.join(runDirectory, `stress-round-${round}`);
    const result = await spawnNode([
      '--expose-gc',
      __filename,
      '--mode=stress',
      `--dir=${directory}`,
      `--count=${options.count}`,
      `--batch-bytes=${options.batchBytes}`,
      `--serializer=${options.serializer}`
    ], { timeoutMs: 120000 });

    const line = result.stdout.split('\n').find(item => item.startsWith('STRESS_RESULT '));
    if (!line) {
      rounds.push({ round, spawnExitCode: result.code, error: 'missing STRESS_RESULT', stderrTail: result.stderr.slice(-1000) });
      continue;
    }
    const report = JSON.parse(line.slice('STRESS_RESULT '.length));
    rounds.push({ round, ...report, spawnExitCode: result.code });
  }

  const successful = rounds.filter(report => report.lineCount === options.count && !report.parseErrorCount && !report.missingOrder);
  const best = successful.slice().sort((a, b) => a.dispatchMs - b.dispatchMs)[0];
  const lowestMemory = successful.slice().sort((a, b) => a.rssAfterFloodMb - b.rssAfterFloodMb)[0];

  checks.push({
    name: `all ${options.count} flood records reach disk in every round`,
    pass: successful.length === rounds.length && rounds.length > 0,
    details: { rounds: rounds.map(report => ({ round: report.round, lineCount: report.lineCount, parseErrorCount: report.parseErrorCount, missingOrder: report.missingOrder, spawnExitCode: report.spawnExitCode })) }
  });
  checks.push({
    name: `flood dispatch is within ${TIME_HARD_LIMIT_MS}ms hard limit`,
    pass: Boolean(best && best.timeHardLimitMet),
    details: { bestDispatchMs: best && best.dispatchMs, rounds: rounds.map(report => report.dispatchMs) }
  });
  checks.push({
    name: `flood dispatch reaches ${TIME_TARGET_MS}ms target`,
    pass: Boolean(best && best.timeTargetMet),
    details: { bestDispatchMs: best && best.dispatchMs, targetMs: TIME_TARGET_MS, rounds: rounds.map(report => report.dispatchMs) }
  });
  checks.push({
    name: `flood resident memory stays within ${MEMORY_LIMIT_MB}MB`,
    pass: Boolean(lowestMemory && lowestMemory.memoryLimitMet && successful.every(report => report.rssAfterFloodMb <= MEMORY_LIMIT_MB)),
    details: {
      limitMb: MEMORY_LIMIT_MB,
      rounds: rounds.map(report => ({ round: report.round, rssAfterFloodMb: report.rssAfterFloodMb, rssAfterCloseMb: report.rssAfterCloseMb }))
    }
  });

  return { rounds, best, lowestMemory };
}

async function main() {
  const options = parseArgs(process.argv);
  if (options.mode === 'stress') {
    return runStressChild(options);
  }
  if (options.mode === 'crash') {
    return runCrashChild(options);
  }

  const startedAt = new Date().toISOString().replace(/[:.]/g, '-');
  const runDirectory = options.dir || path.join(
    REPO_ROOT,
    'artifacts',
    'error-resilience-runs',
    `${startedAt}-${process.pid}`
  );
  fs.mkdirSync(runDirectory, { recursive: true });

  const checks = [];
  const main = await verifyMainError(runDirectory, checks);
  const crash = await verifyCrash(runDirectory, checks);
  const stress = await verifyStress(runDirectory, options, checks);
  const passed = checks.every(check => check.pass);
  const best = stress.best || null;

  const result = {
    generatedAt: new Date().toISOString(),
    passed,
    requirements: {
      count: options.count,
      timeTargetMs: TIME_TARGET_MS,
      timeHardLimitMs: TIME_HARD_LIMIT_MS,
      memoryLimitMb: MEMORY_LIMIT_MB
    },
    paths: { runDirectory, mainLog: main.file, exceptionLog: crash.exceptionFile },
    metrics: best ? {
      bestDispatchMs: best.dispatchMs,
      bestRound: best.round,
      bestRssAfterFloodMb: best.rssAfterFloodMb,
      lowestRssAfterFloodMb: stress.lowestMemory && stress.lowestMemory.rssAfterFloodMb,
      allRoundDispatchMs: stress.rounds.map(report => report.dispatchMs),
      allRoundRssMb: stress.rounds.map(report => report.rssAfterFloodMb)
    } : null,
    checks
  };

  const resultFile = path.join(runDirectory, 'verification.json');
  const latestResultFile = path.join(REPO_ROOT, 'artifacts', 'error-resilience-verification.json');
  fs.writeFileSync(resultFile, `${JSON.stringify(result, null, 2)}\n`);
  fs.mkdirSync(path.dirname(latestResultFile), { recursive: true });
  fs.writeFileSync(latestResultFile, `${JSON.stringify(result, null, 2)}\n`);

  console.log('Winston error resilience verification');
  console.log('-------------------------------------');
  console.log(`Run directory: ${runDirectory}`);
  if (result.metrics) {
    console.log(`500k best dispatch: ${result.metrics.bestDispatchMs}ms (target <= ${TIME_TARGET_MS}, hard <= ${TIME_HARD_LIMIT_MS})`);
    console.log(`500k best RSS: ${result.metrics.bestRssAfterFloodMb}MB (limit ${MEMORY_LIMIT_MB}MB)`);
  }
  checks.forEach(check => {
    console.log(`${check.pass ? 'PASS' : 'FAIL'}  ${check.name}`);
  });
  console.log(`Result JSON: ${latestResultFile}`);

  if (!passed) {
    console.error('\nVerification failed. See verification.json for details.');
    process.exitCode = 1;
  }
}

main().catch(error => {
  console.error(error);
  process.exit(1);
});
