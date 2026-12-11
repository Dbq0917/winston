/* eslint-disable no-sync */

'use strict';

const fs = require('fs');
const os = require('os');
const path = require('path');
const winston = require('../../../../lib/winston');

describe('BatchedFile Transport', () => {
  let directory;

  beforeEach(() => {
    directory = fs.mkdtempSync(path.join(os.tmpdir(), 'winston-batched-file-'));
  });

  afterEach(() => {
    fs.rmSync(directory, { recursive: true, force: true });
  });

  function finishLogger(logger) {
    return new Promise((resolve, reject) => {
      logger.once('error', reject);
      logger.once('finish', resolve);
      logger.end();
    });
  }

  it('coalesces records and preserves order when the logger ends', async () => {
    const filename = path.join(directory, 'app.log');
    const logger = winston.createLogger({
      transports: [
        new winston.transports.BatchedFile({
          filename,
          batchBytes: 1024
        })
      ]
    });

    for (let index = 0; index < 100; index += 1) {
      logger.info(`message ${index}`, { index });
    }

    await finishLogger(logger);

    const lines = fs.readFileSync(filename, 'utf8').trim().split('\n');
    expect(lines).toHaveLength(100);
    lines.forEach((line, index) => {
      const record = JSON.parse(line);
      expect(record.message).toBe(`message ${index}`);
      expect(record.index).toBe(index);
    });
  });

  it('serializes an Error message, stack, and custom fields', async () => {
    const filename = path.join(directory, 'error.log');
    const logger = winston.createLogger({
      format: winston.format.json(),
      transports: [new winston.transports.BatchedFile({ filename })]
    });
    const error = new Error('订单 A-9 处理失败：库存不足');
    error.code = 'E9';
    error.orderId = 'A-9';

    logger.error(error);
    await finishLogger(logger);

    const record = JSON.parse(fs.readFileSync(filename, 'utf8'));
    expect(record.message).toBe('订单 A-9 处理失败：库存不足');
    expect(record.code).toBe('E9');
    expect(record.orderId).toBe('A-9');
    expect(record.stack).toContain('订单 A-9 处理失败：库存不足');
    expect(record.stack).toContain('at ');
  });

  it('flushes a full batch synchronously without retaining the whole flood', () => {
    const filename = path.join(directory, 'flood.log');
    const transport = new winston.transports.BatchedFile({
      filename,
      batchBytes: 4096
    });

    for (let index = 0; index < 5000; index += 1) {
      transport.log({
        [require('triple-beam').MESSAGE]: JSON.stringify({ index, value: 'x'.repeat(32) })
      });
    }

    expect(transport._chunks.length).toBeLessThan(128);
    transport.close();

    const lines = fs.readFileSync(filename, 'utf8').trim().split('\n');
    expect(lines).toHaveLength(5000);
    expect(JSON.parse(lines[4999]).index).toBe(4999);
  });
});
