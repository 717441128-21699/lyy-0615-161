const fs = require('fs');
const path = require('path');
const crypto = require('crypto');
const axios = require('axios');
const FormData = require('form-data');

const SERVER_URL = process.env.SERVER_URL || 'http://localhost:3001';
const PROGRESS_DIR = path.join(__dirname, '.progress');
const DEFAULT_CHUNK_SIZE = 5 * 1024 * 1024;
const MIN_CONCURRENCY = 1;
const MAX_CONCURRENCY = 20;
const DEFAULT_CONCURRENCY = 3;
const RTT_SAMPLE_SIZE = 5;
const AIMD_INCREASE = 1;
const AIMD_DECREASE_FACTOR = 0.5;
const TIMEOUT_MS = 60000;

if (!fs.existsSync(PROGRESS_DIR)) {
  fs.mkdirSync(PROGRESS_DIR, { recursive: true });
}

function md5File(filePath) {
  return new Promise((resolve, reject) => {
    const hash = crypto.createHash('md5');
    const stream = fs.createReadStream(filePath);
    stream.on('data', chunk => hash.update(chunk));
    stream.on('end', () => resolve(hash.digest('hex')));
    stream.on('error', reject);
  });
}

function md5Buffer(buffer) {
  return crypto.createHash('md5').update(buffer).digest('hex');
}

function getProgressPath(fileId) {
  return path.join(PROGRESS_DIR, `${fileId}.json`);
}

function loadProgress(fileId) {
  const p = getProgressPath(fileId);
  if (fs.existsSync(p)) {
    try {
      return JSON.parse(fs.readFileSync(p, 'utf-8'));
    } catch (e) {
      return null;
    }
  }
  return null;
}

function saveProgressSync(fileId, progress) {
  const p = getProgressPath(fileId);
  const tmpPath = p + '.tmp';
  const fd = fs.openSync(tmpPath, 'w');
  fs.writeSync(fd, JSON.stringify(progress, null, 2));
  fs.fsyncSync(fd);
  fs.closeSync(fd);
  fs.renameSync(tmpPath, p);
}

function removeProgress(fileId) {
  const p = getProgressPath(fileId);
  if (fs.existsSync(p)) fs.unlinkSync(p);
}

function generateFileId(filePath, fileSize, fileHash) {
  const base = `${path.basename(filePath)}_${fileSize}_${fileHash}`;
  return crypto.createHash('md5').update(base).digest('hex');
}

class ConcurrencyController {
  constructor(initial = DEFAULT_CONCURRENCY) {
    this.current = initial;
    this.rttSamples = [];
    this.errorStreak = 0;
    this.successStreak = 0;
  }

  recordRtt(rtt) {
    this.rttSamples.push(rtt);
    if (this.rttSamples.length > RTT_SAMPLE_SIZE) {
      this.rttSamples.shift();
    }
  }

  getAvgRtt() {
    if (this.rttSamples.length === 0) return 0;
    return this.rttSamples.reduce((a, b) => a + b, 0) / this.rttSamples.length;
  }

  recordSuccess() {
    this.errorStreak = 0;
    this.successStreak++;
    if (this.successStreak >= this.current * 2) {
      const avgRtt = this.getAvgRtt();
      if (avgRtt > 0 && avgRtt < 3000) {
        this.current = Math.min(MAX_CONCURRENCY, this.current + AIMD_INCREASE);
        this.successStreak = 0;
      }
    }
  }

  recordError() {
    this.successStreak = 0;
    this.errorStreak++;
    if (this.errorStreak >= 2) {
      this.current = Math.max(MIN_CONCURRENCY, Math.floor(this.current * AIMD_DECREASE_FACTOR));
      this.errorStreak = 0;
    }
  }

  get() {
    return this.current;
  }
}

class FileUploader {
  constructor(filePath, options = {}) {
    this.filePath = filePath;
    this.chunkSize = options.chunkSize || DEFAULT_CHUNK_SIZE;
    this.serverUrl = options.serverUrl || SERVER_URL;
    this.concurrencyCtrl = new ConcurrencyController(options.concurrency || DEFAULT_CONCURRENCY);
    this.onProgress = options.onProgress || (() => {});
    this.onConcurrencyChange = options.onConcurrencyChange || (() => {});
  }

  async init() {
    const stat = fs.statSync(this.filePath);
    this.fileSize = stat.size;
    this.fileName = path.basename(this.filePath);
    this.totalChunks = Math.ceil(this.fileSize / this.chunkSize);

    process.stdout.write(`正在计算文件MD5... `);
    this.fileHash = await md5File(this.filePath);
    process.stdout.write(`${this.fileHash}\n`);

    this.fileId = generateFileId(this.filePath, this.fileSize, this.fileHash);

    let progress = loadProgress(this.fileId);
    if (progress) {
      console.log(`发现未完成的上传任务，尝试恢复: fileId=${this.fileId}`);
    } else {
      progress = {
        fileId: this.fileId,
        filePath: this.filePath,
        fileName: this.fileName,
        fileSize: this.fileSize,
        fileHash: this.fileHash,
        chunkSize: this.chunkSize,
        totalChunks: this.totalChunks,
        uploadedChunks: [],
        chunkHashes: {},
        status: 'pending'
      };
      saveProgressSync(this.fileId, progress);
    }
    this.progress = progress;

    process.stdout.write(`正在查询服务端状态... `);
    const initResp = await axios.post(`${this.serverUrl}/api/init`, {
      fileId: this.fileId,
      fileName: this.fileName,
      fileSize: this.fileSize,
      chunkSize: this.chunkSize,
      totalChunks: this.totalChunks,
      fileHash: this.fileHash
    });

    const serverUploaded = initResp.data.uploadedChunks || [];
    console.log(`服务端已有 ${serverUploaded.length}/${this.totalChunks} 分片`);

    if (initResp.data.status === 'completed') {
      console.log('服务端已存在完整文件，上传完成');
      this.progress.status = 'completed';
      saveProgressSync(this.fileId, this.progress);
      return true;
    }

    const merged = new Set([...this.progress.uploadedChunks, ...serverUploaded]);
    this.progress.uploadedChunks = Array.from(merged).sort((a, b) => a - b);
    saveProgressSync(this.fileId, this.progress);

    return false;
  }

  readChunk(index) {
    const start = index * this.chunkSize;
    const end = Math.min(start + this.chunkSize, this.fileSize);
    const size = end - start;
    const buffer = Buffer.alloc(size);
    const fd = fs.openSync(this.filePath, 'r');
    fs.readSync(fd, buffer, 0, size, start);
    fs.closeSync(fd);
    return buffer;
  }

  async uploadChunk(index) {
    const buffer = this.readChunk(index);
    const chunkHash = md5Buffer(buffer);

    if (this.progress.chunkHashes[index] && this.progress.chunkHashes[index] !== chunkHash) {
      console.warn(`分片${index}的hash已变化，可能文件被修改，重新计算`);
    }
    this.progress.chunkHashes[index] = chunkHash;

    const form = new FormData();
    form.append('fileId', this.fileId);
    form.append('chunkIndex', index.toString());
    form.append('chunkHash', chunkHash);
    form.append('chunk', buffer, { filename: `chunk_${index}`, contentType: 'application/octet-stream' });

    const startTime = Date.now();
    try {
      const resp = await axios.post(`${this.serverUrl}/api/upload`, form, {
        headers: form.getHeaders(),
        timeout: TIMEOUT_MS,
        maxContentLength: Infinity,
        maxBodyLength: Infinity
      });
      const rtt = Date.now() - startTime;
      this.concurrencyCtrl.recordRtt(rtt);
      this.concurrencyCtrl.recordSuccess();

      if (!resp.data.skipped) {
        this.progress.uploadedChunks.push(index);
        this.progress.uploadedChunks.sort((a, b) => a - b);
        saveProgressSync(this.fileId, this.progress);
      }
      return { success: true, index, rtt, skipped: resp.data.skipped || false };
    } catch (err) {
      this.concurrencyCtrl.recordError();
      return { success: false, index, error: err.message };
    }
  }

  async upload() {
    const alreadyDone = await this.init();
    if (alreadyDone) return true;

    const pending = [];
    for (let i = 0; i < this.totalChunks; i++) {
      if (!this.progress.uploadedChunks.includes(i)) {
        pending.push(i);
      }
    }

    console.log(`待上传分片: ${pending.length}/${this.totalChunks}`);
    console.log(`初始并发数: ${this.concurrencyCtrl.get()}`);

    let cursor = 0;
    let active = 0;
    let failed = [];
    const results = new Map();

    const startAll = () => {
      const prevConcurrency = this.concurrencyCtrl.get();
      while (active < this.concurrencyCtrl.get() && cursor < pending.length) {
        const idx = pending[cursor++];
        active++;
        this.uploadChunk(idx).then(result => {
          active--;
          results.set(idx, result);
          this.onProgress({
            uploaded: this.progress.uploadedChunks.length,
            total: this.totalChunks,
            percent: (this.progress.uploadedChunks.length / this.totalChunks * 100).toFixed(1)
          });
          if (!result.success) {
            failed.push(idx);
          }
          if (this.concurrencyCtrl.get() !== prevConcurrency) {
            this.onConcurrencyChange(this.concurrencyCtrl.get());
          }
          startAll();
        });
      }

      if (active === 0 && cursor >= pending.length) {
        done();
      }
    };

    let doneResolve;
    const donePromise = new Promise(r => doneResolve = r);
    const done = () => doneResolve();

    startAll();
    await donePromise;

    if (failed.length > 0) {
      const retryFailed = failed.filter(i => {
        const r = results.get(i);
        return r && !r.success;
      });
      if (retryFailed.length > 0) {
        console.log(`\n${retryFailed.length} 个分片上传失败，尝试重试...`);
        for (const idx of retryFailed.slice(0, 3)) {
          const r = await this.uploadChunk(idx);
          results.set(idx, r);
          if (r.success) {
            failed = failed.filter(i => i !== idx);
          }
        }
      }
    }

    if (failed.length > 0) {
      console.error(`仍有 ${failed.length} 个分片失败，已保存进度，下次运行将自动续传`);
      return false;
    }

    console.log(`\n所有分片上传完成，正在请求合并...`);
    const mergeResp = await axios.post(`${this.serverUrl}/api/merge`, { fileId: this.fileId });
    if (mergeResp.data.fileHash === this.fileHash) {
      console.log(`✓ 合并成功！文件保存至: ${mergeResp.data.filePath}`);
      this.progress.status = 'completed';
      saveProgressSync(this.fileId, this.progress);
      removeProgress(this.fileId);
      return true;
    } else {
      console.error(`✗ 合并校验失败`);
      return false;
    }
  }
}

async function main() {
  const args = process.argv.slice(2);
  if (args.length < 1) {
    console.log('用法: node client.js <文件路径> [分片大小(MB)] [初始并发数]');
    console.log('示例: node client.js ./test-large.zip 5 3');
    process.exit(1);
  }

  const filePath = path.resolve(args[0]);
  if (!fs.existsSync(filePath)) {
    console.error(`文件不存在: ${filePath}`);
    process.exit(1);
  }

  const chunkSize = args[1] ? parseInt(args[1]) * 1024 * 1024 : DEFAULT_CHUNK_SIZE;
  const concurrency = args[2] ? parseInt(args[2]) : DEFAULT_CONCURRENCY;

  const stat = fs.statSync(filePath);
  console.log(`文件: ${filePath}`);
  console.log(`大小: ${(stat.size / 1024 / 1024).toFixed(2)} MB`);
  console.log(`分片大小: ${(chunkSize / 1024 / 1024)} MB`);
  console.log(`总分片数: ${Math.ceil(stat.size / chunkSize)}`);
  console.log(`服务端: ${SERVER_URL}`);
  console.log('');

  const uploader = new FileUploader(filePath, {
    chunkSize,
    concurrency,
    onProgress: (p) => {
      process.stdout.write(`\r进度: ${p.uploaded}/${p.total} (${p.percent}%)  并发: ${uploader.concurrencyCtrl.get()}   `);
    },
    onConcurrencyChange: (c) => {
      console.log(`\n[动态调节] 并发数调整为: ${c}`);
    }
  });

  try {
    const success = await uploader.upload();
    process.exit(success ? 0 : 1);
  } catch (err) {
    console.error('\n上传出错:', err.message);
    process.exit(1);
  }
}

if (require.main === module) {
  main();
}

module.exports = { FileUploader, ConcurrencyController, md5File, md5Buffer };
