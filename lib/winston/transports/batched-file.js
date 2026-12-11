/* eslint-disable max-statements, no-sync, callback-return, no-nested-ternary, no-undefined */
/**
 * batched-file.js: Bounded batch file transport for high-volume logging.
 *
 * (C) 2010 Charlie Robbins
 * MIT LICENCE
 */

'use strict';

const fs = require('fs');
const os = require('os');
const path = require('path');
const { MESSAGE } = require('triple-beam');
const TransportStream = require('winston-transport');

const DEFAULT_BATCH_BYTES = 256 * 1024;
const DEFAULT_MAX_BATCH_RECORDS = 20000;

module.exports = class BatchedFile extends TransportStream {
  constructor(options = {}) {
    super(options);

    if (!options.filename) {
      throw new Error('BatchedFile requires a filename');
    }

    this.name = options.name || 'batched-file';
    this._basename = path.basename(options.filename);
    this.dirname = options.dirname || path.dirname(options.filename);
    this.filename = path.join(this.dirname, this._basename);
    this.eol = typeof options.eol === 'string' ? options.eol : os.EOL;
    this.batchBytes = Number.isFinite(options.batchBytes) && options.batchBytes > 0
      ? options.batchBytes
      : DEFAULT_BATCH_BYTES;
    this.maxBatchRecords = Number.isFinite(options.maxBatchRecords) && options.maxBatchRecords > 0
      ? options.maxBatchRecords
      : DEFAULT_MAX_BATCH_RECORDS;

    this._chunks = [];
    this._pendingBytes = 0;
    this._batchTimer = null;
    this._finishScheduled = false;
    this._closed = false;

    fs.mkdirSync(this.dirname, { recursive: true });
    this._fd = fs.openSync(this.filename, 'a');
  }

  log(info, callback = () => {}) {
    if (this.silent) {
      callback();
      return true;
    }

    const message = info[MESSAGE] !== undefined
      ? info[MESSAGE]
      : (typeof info.message === 'string' ? info.message : JSON.stringify(info));
    const chunk = Buffer.from(`${message}${this.eol}`);

    this._chunks.push(chunk);
    this._pendingBytes += chunk.length;

    if (
      this._pendingBytes >= this.batchBytes ||
      this._chunks.length >= this.maxBatchRecords
    ) {
      this.flush();
    } else {
      this._scheduleFlush();
    }

    callback();

    if (this._ending) {
      this._scheduleFinish();
    }

    return true;
  }

  flush() {
    if (this._batchTimer) {
      clearImmediate(this._batchTimer);
      this._batchTimer = null;
    }

    const chunks = this._chunks;
    const bytes = this._pendingBytes;
    if (!chunks.length) {
      return 0;
    }

    this._chunks = [];
    this._pendingBytes = 0;

    const batch = Buffer.concat(chunks, bytes);
    let offset = 0;
    while (offset < batch.length) {
      const written = fs.writeSync(this._fd, batch, offset, batch.length - offset);
      if (!written || written <= 0) {
        throw new Error('BatchedFile short write');
      }
      offset += written;
    }

    this.emit('flush', { bytes: batch.length, records: chunks.length });
    return batch.length;
  }

  close(callback) {
    try {
      this.flush();
      if (!this._closed) {
        fs.closeSync(this._fd);
        this._closed = true;
      }
      this.emit('closed');
      if (typeof callback === 'function') {
        callback();
      }
    } catch (error) {
      this.emit('error', error);
      if (typeof callback === 'function') {
        callback(error);
      }
    }
  }

  _final(callback) {
    try {
      this.flush();
      if (!this._closed) {
        fs.closeSync(this._fd);
        this._closed = true;
      }
      callback();
    } catch (error) {
      callback(error);
    }
  }

  _scheduleFlush() {
    if (this._batchTimer) {
      return;
    }
    this._batchTimer = setImmediate(() => {
      this._batchTimer = null;
      try {
        this.flush();
      } catch (error) {
        this.emit('error', error);
      }
    });
  }

  _scheduleFinish() {
    if (this._finishScheduled) {
      return;
    }
    this._finishScheduled = true;
    setImmediate(() => {
      try {
        this.flush();
        this.emit('finish');
      } catch (error) {
        this.emit('error', error);
      }
    });
  }
};
