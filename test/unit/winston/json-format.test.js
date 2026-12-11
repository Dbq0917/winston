'use strict';

const { MESSAGE } = require('triple-beam');
const jsonFormat = require('../../../lib/winston/json-format');

describe('Winston error-aware JSON format', () => {
  it('preserves an Error message, stack, and custom fields', () => {
    const format = jsonFormat();
    const error = new Error('订单 A-9 处理失败');
    error.code = 'E9';
    error.orderId = 'A-9';
    error.level = 'error';

    const transformed = format.transform(error, format.options);
    const record = JSON.parse(transformed[MESSAGE]);

    expect(record.message).toBe('订单 A-9 处理失败');
    expect(record.code).toBe('E9');
    expect(record.orderId).toBe('A-9');
    expect(record.stack).toContain('订单 A-9 处理失败');
    expect(record.stack).toContain('at ');
  });

  it('preserves a nested Error object used by exception handlers', () => {
    const format = jsonFormat();
    const error = new Error('uncaught failure');
    const info = {
      level: 'error',
      message: 'uncaughtException: uncaught failure',
      error
    };

    const transformed = format.transform(info, format.options);
    const record = JSON.parse(transformed[MESSAGE]);

    expect(record.error).toEqual(expect.objectContaining({
      name: 'Error',
      message: 'uncaught failure'
    }));
    expect(record.error.stack).toContain('uncaught failure');
  });

  it('serializes ordinary metadata without losing fields', () => {
    const format = jsonFormat();
    const info = { level: 'error', code: 'E9', orderId: 'A-9' };

    const transformed = format.transform(info, format.options);
    const record = JSON.parse(transformed[MESSAGE]);

    expect(record).toEqual({ level: 'error', code: 'E9', orderId: 'A-9' });
  });

  it('composes with a user-provided replacer', () => {
    const format = jsonFormat({
      replacer(key, value) {
        return key === 'secret' ? '[redacted]' : value;
      }
    });
    const info = { secret: 'top-secret', orderId: 'A-9' };

    const transformed = format.transform(info, format.options);
    const record = JSON.parse(transformed[MESSAGE]);

    expect(record.secret).toBe('[redacted]');
    expect(record.orderId).toBe('A-9');
  });
});
