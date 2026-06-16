const fs = require('fs');
const path = require('path');
const crypto = require('crypto');
const axios = require('axios');
const FormData = require('form-data');
const readline = require('readline');

const SERVER_URL = process.env.SERVER_URL || 'http://localhost:3001';
const PROGRESS_DIR = path.join(__dirname, '.progress');
const QUEUE_FILE = path.join(PROGRESS_DIR, 'queue.json');
const DEFAULT_CHUNK_SIZE = 5 * 1024 * 1024;
const MIN_CONCURRENCY = 1;
const MAX_CONCURRENCY = 10;
const SAFE_MAX_INITIAL = 6;
const DEFAULT_CONCURRENCY = 3;
const RTT_SAMPLE_SIZE = 8;
const SPEED_SAMPLE_SIZE = 10;
const AIMD_INCREASE = 1;
const AIMD_DECREASE_FACTOR = 0.5;
const TIMEOUT_MS = 60000;
const MAX_ACTIVE_TASKS = 2;

[PROGRESS_DIR].forEach(dir => {
  if (!fs.existsSync(dir)) fs.mkdirSync(dir, { recursive: true });
});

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

function formatBytes(bytes) {
  if (bytes < 1024) return bytes + ' B';
  if (bytes < 1048576) return (bytes / 1024).toFixed(1) + ' KB';
  if (bytes < 1073741824) return (bytes / 1048576).toFixed(1) + ' MB';
  return (bytes / 1073741824).toFixed(2) + ' GB';
}

function formatTime(seconds) {
  if (!isFinite(seconds) || seconds < 0) return '--';
  if (seconds < 60) return Math.round(seconds) + 's';
  const m = Math.floor(seconds / 60);
  const s = Math.round(seconds % 60);
  if (m < 60) return `${m}m${s}s`;
  const h = Math.floor(m / 60);
  const mm = m % 60;
  return `${h}h${mm}m`;
}

function atomicWriteJsonSync(filePath, data) {
  const tmpPath = filePath + '.tmp';
  const fd = fs.openSync(tmpPath, 'w');
  fs.writeSync(fd, JSON.stringify(data, null, 2));
  fs.fsyncSync(fd);
  fs.closeSync(fd);
  fs.renameSync(tmpPath, filePath);
}

function getProgressPath(fileId) {
  return path.join(PROGRESS_DIR, `${fileId}.json`);
}

function loadProgress(fileId) {
  const p = getProgressPath(fileId);
  if (fs.existsSync(p)) {
    try { return JSON.parse(fs.readFileSync(p, 'utf-8')); } catch (e) { return null; }
  }
  return null;
}

function saveProgressSync(fileId, progress) {
  atomicWriteJsonSync(getProgressPath(fileId), progress);
}

function removeProgress(fileId) {
  const p = getProgressPath(fileId);
  if (fs.existsSync(p)) fs.unlinkSync(p);
}

function generateFileId(filePath, fileSize, fileHash) {
  const base = `${path.basename(filePath)}_${fileSize}_${fileHash}`;
  return crypto.createHash('md5').update(base).digest('hex');
}

function loadQueue() {
  if (fs.existsSync(QUEUE_FILE)) {
    try { return JSON.parse(fs.readFileSync(QUEUE_FILE, 'utf-8')); } catch (e) {}
  }
  return [];
}

function saveQueue(queue) {
  atomicWriteJsonSync(QUEUE_FILE, queue);
}

function askQuestion(question) {
  const rl = readline.createInterface({ input: process.stdin, output: process.stdout });
  return new Promise(resolve => rl.question(question, answer => { rl.close(); resolve(answer.trim()); }));
}

class EnhancedConcurrencyController {
  constructor(initial = DEFAULT_CONCURRENCY, taskName = 'task') {
    const clamped = Math.max(MIN_CONCURRENCY, Math.min(SAFE_MAX_INITIAL, initial));
    this.initial = clamped;
    this.current = clamped;
    this.taskName = taskName;
    this.rttSamples = [];
    this.speedSamples = [];
    this.errorStreak = 0;
    this.successStreak = 0;
    this.timeoutCount = 0;
    this.totalChunks = 0;
    this.errorCount = 0;
    this.lastChangeReasons = [];
    if (clamped !== initial) {
      this.lastChangeReasons.push(`[${taskName}] 初始并发 ${initial} 超出安全范围[${MIN_CONCURRENCY},${SAFE_MAX_INITIAL}]，已钳制为 ${clamped}`);
    }
  }

  clamp(val) {
    return Math.max(MIN_CONCURRENCY, Math.min(MAX_CONCURRENCY, val));
  }

  recordRtt(rtt) {
    this.rttSamples.push(rtt);
    if (this.rttSamples.length > RTT_SAMPLE_SIZE) this.rttSamples.shift();
  }

  recordSpeed(bytesPerSec) {
    this.speedSamples.push(bytesPerSec);
    if (this.speedSamples.length > SPEED_SAMPLE_SIZE) this.speedSamples.shift();
  }

  getAvgRtt() {
    if (this.rttSamples.length === 0) return 0;
    return this.rttSamples.reduce((a, b) => a + b, 0) / this.rttSamples.length;
  }

  getAvgSpeed() {
    if (this.speedSamples.length === 0) return 0;
    return this.speedSamples.reduce((a, b) => a + b, 0) / this.speedSamples.length;
  }

  getErrorRate() {
    if (this.totalChunks === 0) return 0;
    return this.errorCount / this.totalChunks;
  }

  takeReasons() {
    const r = this.lastChangeReasons;
    this.lastChangeReasons = [];
    return r;
  }

  recordSuccess(chunkSize, rtt) {
    this.totalChunks++;
    this.errorStreak = 0;
    this.successStreak++;
    if (rtt) this.recordRtt(rtt);
    if (chunkSize && rtt) this.recordSpeed((chunkSize * 1000) / Math.max(1, rtt));

    const prev = this.current;
    if (this.successStreak >= Math.max(4, this.current * 2)) {
      const avgRtt = this.getAvgRtt();
      const errRate = this.getErrorRate();
      const canIncrease =
        (avgRtt === 0 || avgRtt < 3000) &&
        errRate < 0.05 &&
        this.timeoutCount === 0;

      if (canIncrease) {
        this.current = this.clamp(this.current + AIMD_INCREASE);
        if (this.current !== prev) {
          const reasons = [];
          if (avgRtt > 0) reasons.push(`RTT=${Math.round(avgRtt)}ms`);
          reasons.push(`成功率=${((1 - errRate) * 100).toFixed(0)}%`);
          this.lastChangeReasons.push(`[${this.taskName}] 并发 ${prev}→${this.current} (加性增: ${reasons.join(', ')})`);
        }
        this.successStreak = 0;
      }
      this.timeoutCount = 0;
    }
  }

  recordError(isTimeout = false) {
    this.totalChunks++;
    this.errorCount++;
    this.successStreak = 0;
    this.errorStreak++;
    if (isTimeout) this.timeoutCount++;

    const prev = this.current;
    let trigger = false;
    let reason = '';

    if (isTimeout) {
      trigger = true;
      reason = `连续超时，当前已累计${this.timeoutCount}次`;
    } else if (this.errorStreak >= 2) {
      trigger = true;
      reason = `连续出错 ${this.errorStreak} 次`;
    } else if (this.getErrorRate() > 0.2 && this.totalChunks >= 5) {
      trigger = true;
      reason = `错误率 ${(this.getErrorRate() * 100).toFixed(0)}% 超过阈值20%`;
    }

    if (trigger) {
      const newVal = this.clamp(Math.floor(this.current * AIMD_DECREASE_FACTOR));
      if (newVal !== prev) {
        this.current = newVal;
        this.lastChangeReasons.push(`[${this.taskName}] 并发 ${prev}→${this.current} (乘性减: ${reason})`);
      }
      this.errorStreak = 0;
    }
  }

  get() { return this.current; }
}

const PARAM_CONFLICT_ACTIONS = {
  KEEP_OLD: 'keep_old',
  RESTART: 'restart',
  ASK: 'ask'
};

class TaskUploader {
  constructor(task, options = {}) {
    this.task = task;
    this.filePath = task.filePath;
    this.chunkSize = task.chunkSize;
    this.serverUrl = task.serverUrl || SERVER_URL;
    this.conflictAction = options.conflictAction || PARAM_CONFLICT_ACTIONS.ASK;
    this.log = options.log || (() => {});
    this.onStateChange = options.onStateChange || (() => {});
    this.stats = {
      startTime: 0,
      bytesUploaded: 0,
      lastBytes: 0,
      lastTickTime: 0,
      currentSpeed: 0,
      avgSpeed: 0
    };
    this.concurrencyCtrl = new EnhancedConcurrencyController(
      task.concurrency || DEFAULT_CONCURRENCY,
      path.basename(this.filePath).slice(0, 10)
    );
  }

  setState(state, extra = {}) {
    Object.assign(this.task, extra, { status: state, updatedAt: Date.now() });
    this.onStateChange(this.task);
  }

  async checkParamConflict() {
    const stat = fs.statSync(this.filePath);
    this.fileSize = stat.size;
    this.fileName = path.basename(this.filePath);
    this.totalChunks = Math.ceil(this.fileSize / this.chunkSize);

    this.fileHash = await md5File(this.filePath);
    this.fileId = generateFileId(this.filePath, this.fileSize, this.fileHash);

    const prev = this.task.fileId ? loadProgress(this.task.fileId) : null;
    const savedParams = prev ? {
      fileId: prev.fileId,
      filePath: prev.filePath,
      fileName: prev.fileName,
      fileSize: prev.fileSize,
      fileHash: prev.fileHash,
      chunkSize: prev.chunkSize
    } : null;

    if (!savedParams) return { action: 'new', fileId: this.fileId };

    const conflicts = [];
    if (savedParams.chunkSize !== this.chunkSize) {
      conflicts.push(`分片大小: ${(savedParams.chunkSize/1024/1024).toFixed(0)}MB → ${(this.chunkSize/1024/1024).toFixed(0)}MB`);
    }
    if (savedParams.fileName !== this.fileName) {
      conflicts.push(`文件名: ${savedParams.fileName} → ${this.fileName}`);
    }
    if (savedParams.filePath !== this.filePath) {
      conflicts.push(`路径: ${savedParams.filePath} → ${this.filePath}`);
    }
    if (savedParams.fileHash !== this.fileHash) {
      conflicts.push(`文件内容已改变 (MD5不同)`);
    }
    if (savedParams.fileSize !== this.fileSize) {
      conflicts.push(`文件大小: ${savedParams.fileSize} → ${this.fileSize}`);
    }

    if (conflicts.length === 0) {
      return { action: 'reuse', fileId: this.fileId };
    }

    this.log(`⚠ 参数冲突，与上次上传不一致:`);
    conflicts.forEach(c => this.log(`  - ${c}`));

    if (savedParams.fileHash !== this.fileHash || savedParams.fileSize !== this.fileSize) {
      this.log(`✗ 文件内容或大小已变，必须重新开始（旧分片已失效）`);
      return { action: 'restart_force', oldFileId: savedParams.fileId, fileId: this.fileId };
    }

    if (savedParams.chunkSize !== this.chunkSize) {
      this.log(`✗ 分片大小变化，必须重新开始（无法合并不同分片的任务）`);
      return { action: 'restart_force', oldFileId: savedParams.fileId, fileId: this.fileId };
    }

    let answer = this.conflictAction;
    if (answer === PARAM_CONFLICT_ACTIONS.ASK) {
      answer = await askQuestion('如何处理？[K=沿用旧任务(推荐), R=重新开始] : ');
      answer = answer.toLowerCase().startsWith('r') ? PARAM_CONFLICT_ACTIONS.RESTART : PARAM_CONFLICT_ACTIONS.KEEP_OLD;
    }

    if (answer === PARAM_CONFLICT_ACTIONS.RESTART) {
      return { action: 'restart', oldFileId: savedParams.fileId, fileId: this.fileId };
    }

    this.log(`→ 沿用旧任务参数`);
    this.chunkSize = savedParams.chunkSize;
    this.totalChunks = Math.ceil(this.fileSize / this.chunkSize);
    this.fileId = savedParams.fileId;
    return { action: 'reuse_adjusted', fileId: this.fileId };
  }

  async init() {
    const conflict = await this.checkParamConflict();

    if (conflict.action === 'restart_force' || conflict.action === 'restart') {
      if (conflict.oldFileId) removeProgress(conflict.oldFileId);
      this.log(`→ 已清除旧任务，开始新任务 fileId=${this.fileId.slice(0,8)}...`);
    }

    this.task.fileId = this.fileId;
    this.task.fileName = this.fileName;
    this.task.fileSize = this.fileSize;
    this.task.fileHash = this.fileHash;
    this.task.chunkSize = this.chunkSize;
    this.task.totalChunks = this.totalChunks;
    this.onStateChange(this.task);

    let progress = loadProgress(this.fileId);
    if (!progress) {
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

    const initResp = await axios.post(`${this.serverUrl}/api/init`, {
      fileId: this.fileId,
      fileName: this.fileName,
      fileSize: this.fileSize,
      chunkSize: this.chunkSize,
      totalChunks: this.totalChunks,
      fileHash: this.fileHash
    });

    const serverUploaded = initResp.data.uploadedChunks || [];

    if (initResp.data.status === 'completed') {
      this.progress.status = 'completed';
      saveProgressSync(this.fileId, this.progress);
      removeProgress(this.fileId);
      return true;
    }

    const merged = new Set([...(this.progress.uploadedChunks || []), ...serverUploaded]);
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

  updateStats(chunkSize, rtt) {
    const now = Date.now();
    this.stats.bytesUploaded += chunkSize;
    if (this.stats.lastTickTime === 0) {
      this.stats.lastTickTime = now;
      this.stats.startTime = now;
      this.stats.lastBytes = 0;
    }
    const dt = (now - this.stats.lastTickTime) / 1000;
    if (dt >= 0.5) {
      const delta = this.stats.bytesUploaded - this.stats.lastBytes;
      this.stats.currentSpeed = delta / dt;
      this.stats.lastTickTime = now;
      this.stats.lastBytes = this.stats.bytesUploaded;
    }
    const totalDt = (now - this.stats.startTime) / 1000;
    this.stats.avgSpeed = totalDt > 0 ? this.stats.bytesUploaded / totalDt : 0;

    if (rtt && chunkSize) {
      this.concurrencyCtrl.recordSpeed((chunkSize * 1000) / Math.max(1, rtt));
    }
  }

  getEta() {
    const uploaded = this.progress.uploadedChunks.length;
    const remaining = this.totalChunks - uploaded;
    if (remaining === 0) return 0;
    const avgBytesPerChunk = this.chunkSize;
    const remainingBytes = remaining * avgBytesPerChunk - (avgBytesPerChunk - (this.fileSize - uploaded * avgBytesPerChunk));
    const speed = this.stats.avgSpeed || this.stats.currentSpeed;
    if (!speed || speed <= 0) return Infinity;
    return Math.max(0, remainingBytes) / speed;
  }

  getSnapshot() {
    return {
      uploaded: this.progress.uploadedChunks.length,
      total: this.totalChunks,
      percent: this.totalChunks ? (this.progress.uploadedChunks.length / this.totalChunks * 100) : 0,
      currentSpeed: this.stats.currentSpeed,
      avgSpeed: this.stats.avgSpeed,
      eta: this.getEta(),
      concurrency: this.concurrencyCtrl.get(),
      fileSize: this.fileSize,
      bytesUploaded: this.progress.uploadedChunks.length * this.chunkSize,
      reasons: this.concurrencyCtrl.takeReasons()
    };
  }

  async uploadChunk(index) {
    const buffer = this.readChunk(index);
    const chunkHash = md5Buffer(buffer);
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
      this.concurrencyCtrl.recordSuccess(buffer.length, rtt);
      this.updateStats(buffer.length, rtt);

      if (!resp.data.skipped) {
        this.progress.uploadedChunks.push(index);
        this.progress.uploadedChunks.sort((a, b) => a - b);
        saveProgressSync(this.fileId, this.progress);
      }
      return { success: true, index, rtt, skipped: resp.data.skipped || false, bytes: buffer.length };
    } catch (err) {
      const isTimeout = err.code === 'ECONNABORTED' || /timeout/i.test(err.message);
      this.concurrencyCtrl.recordError(isTimeout);
      return { success: false, index, error: err.message, isTimeout };
    }
  }

  async upload() {
    this.setState('initializing');
    this.log(`📄 ${this.fileName} (${formatBytes(this.fileSize)})`);

    const alreadyDone = await this.init();
    if (alreadyDone) {
      this.setState('completed');
      this.log(`  ✓ 服务端已存在完整文件`);
      return true;
    }

    const pending = [];
    for (let i = 0; i < this.totalChunks; i++) {
      if (!this.progress.uploadedChunks.includes(i)) pending.push(i);
    }

    this.log(`  📊 分片: ${this.totalChunks}×${formatBytes(this.chunkSize)}  待传: ${pending.length}  并发: ${this.concurrencyCtrl.get()}`);
    this.setState('uploading');

    let cursor = 0;
    let active = 0;
    let failed = [];
    const results = new Map();
    let doneResolve;
    const donePromise = new Promise(r => doneResolve = r);

    const startAll = () => {
      while (active < this.concurrencyCtrl.get() && cursor < pending.length) {
        const idx = pending[cursor++];
        active++;
        this.uploadChunk(idx).then(result => {
          active--;
          results.set(idx, result);
          if (!result.success) failed.push(idx);
          startAll();
        });
      }
      if (active === 0 && cursor >= pending.length) doneResolve();
    };

    startAll();
    await donePromise;

    if (failed.length > 0) {
      const toRetry = failed.filter(i => {
        const r = results.get(i);
        return r && !r.success;
      });
      this.log(`  ⚠ ${toRetry.length} 个分片失败，尝试重试最多3次...`);
      let retried = 0;
      for (const idx of toRetry) {
        if (retried >= 3) break;
        const r = await this.uploadChunk(idx);
        results.set(idx, r);
        if (r.success) {
          failed = failed.filter(i => i !== idx);
          retried++;
        }
      }
    }

    if (failed.length > 0) {
      this.setState('failed', { error: `${failed.length} 个分片失败` });
      this.log(`  ✗ 仍有 ${failed.length} 个分片失败，进度已保存`);
      return false;
    }

    this.setState('merging');
    this.log(`  🔗 所有分片完成，正在请求合并...`);
    try {
      const mergeResp = await axios.post(`${this.serverUrl}/api/merge`, { fileId: this.fileId });
      if (mergeResp.data.fileHash === this.fileHash) {
        this.setState('completed');
        this.progress.status = 'completed';
        saveProgressSync(this.fileId, this.progress);
        removeProgress(this.fileId);
        this.log(`  ✓ 合并成功: ${mergeResp.data.filePath}`);
        return true;
      } else {
        this.setState('failed', { error: '合并校验失败' });
        this.log(`  ✗ 合并校验失败，hash不匹配`);
        return false;
      }
    } catch (err) {
      this.setState('failed', { error: err.message });
      this.log(`  ✗ 合并出错: ${err.message}`);
      return false;
    }
  }
}

class TaskQueue {
  constructor() {
    this.tasks = loadQueue();
    this.renderTimer = null;
    this.reasonsBuffer = [];
  }

  addTasks(filePaths, options = {}) {
    const chunkSize = (options.chunkSize || DEFAULT_CHUNK_SIZE);
    const concurrency = options.concurrency || DEFAULT_CONCURRENCY;
    const serverUrl = SERVER_URL;

    const added = [];
    for (const fp of filePaths) {
      const absPath = path.resolve(fp);
      if (!fs.existsSync(absPath)) {
        console.error(`⚠ 文件不存在，已跳过: ${absPath}`);
        continue;
      }
      if (this.tasks.some(t => t.filePath === absPath && (t.status === 'pending' || t.status === 'uploading' || t.status === 'initializing' || t.status === 'merging'))) {
        console.error(`⚠ 任务已在队列中，已跳过: ${path.basename(absPath)}`);
        continue;
      }
      const task = {
        id: crypto.randomBytes(4).toString('hex'),
        filePath: absPath,
        chunkSize,
        concurrency,
        serverUrl,
        status: 'queued',
        createdAt: Date.now(),
        updatedAt: Date.now()
      };
      this.tasks.push(task);
      added.push(task);
    }
    this.save();
    return added;
  }

  save() {
    saveQueue(this.tasks.filter(t =>
      t.status === 'queued' || t.status === 'uploading' ||
      t.status === 'initializing' || t.status === 'merging' ||
      t.status === 'failed'
    ));
  }

  render() {
    const width = 78;
    const header = `╔${'═'.repeat(width - 2)}╗`;
    const footer = `╚${'═'.repeat(width - 2)}╝`;
    const sep = `╠${'═'.repeat(width - 2)}╣`;

    let lines = [];
    lines.push('');
    lines.push(header);
    lines.push(`║  文件传输队列  ${' '.repeat(width - 16 - 17)}${new Date().toLocaleTimeString()}  ║`);
    lines.push(sep);

    const pending = this.tasks.filter(t => t.status === 'queued').length;
    const active = this.tasks.filter(t => ['initializing','uploading','merging'].includes(t.status)).length;
    const done = this.tasks.filter(t => t.status === 'completed').length;
    const failed = this.tasks.filter(t => t.status === 'failed').length;
    lines.push(`║  队列: 等待=${pending}  运行中=${active}  完成=${done}  失败=${failed}${' '.repeat(width - 2 - 22 - String(pending+active+done+failed).length * 2)}║`);
    lines.push(sep);

    for (const task of this.tasks) {
      const name = path.basename(task.filePath);
      const nameCut = name.length > 28 ? name.slice(0, 25) + '...' : name.padEnd(28);
      const statusIcon = {
        queued: '⏳ 等待',
        initializing: '🔧 初始化',
        uploading: '⬆  上传中',
        merging: '🔗 合并中',
        completed: '✅ 完成',
        failed: '❌ 失败'
      }[task.status] || task.status;

      const uploader = this._uploaders ? this._uploaders.get(task.id) : null;
      const snap = uploader ? uploader.getSnapshot() : null;

      if (snap && task.status === 'uploading') {
        const barW = 22;
        const filled = Math.floor(snap.percent / 100 * barW);
        const bar = '█'.repeat(filled) + '░'.repeat(barW - filled);
        const pct = snap.percent.toFixed(1).padStart(5) + '%';
        const speed = formatBytes(snap.avgSpeed || snap.currentSpeed || 0).padStart(9) + '/s';
        const eta = 'ETA:' + formatTime(snap.eta).padStart(6);
        const cc = `C=${snap.concurrency}`.padStart(5);
        lines.push(`║ ${nameCut} ${statusIcon.padEnd(7)} ${bar} ${pct} ${speed} ${eta} ${cc} ║`);
        if (snap.reasons && snap.reasons.length > 0) {
          for (const r of snap.reasons) {
            this.reasonsBuffer.push(r);
          }
        }
      } else if (task.status === 'completed') {
        lines.push(`║ ${nameCut} ${statusIcon.padEnd(7)}${' '.repeat(width - 2 - 29 - 7)}║`);
      } else if (task.status === 'failed') {
        const err = (task.error || '').toString().slice(0, width - 2 - 29 - 7);
        lines.push(`║ ${nameCut} ${statusIcon.padEnd(7)} ${err}${' '.repeat(width - 2 - 29 - 8 - err.length)}║`);
      } else {
        const size = task.fileSize ? formatBytes(task.fileSize).padStart(9) : '         ';
        lines.push(`║ ${nameCut} ${statusIcon.padEnd(7)} ${size}${' '.repeat(width - 2 - 29 - 8 - 9)}║`);
      }
    }

    lines.push(footer);

    if (this.reasonsBuffer.length > 0) {
      lines.push('');
      lines.push('  ┌─ 并发调节日志 ─');
      for (const r of this.reasonsBuffer.slice(-6)) {
        lines.push('  │ ' + r);
      }
      this.reasonsBuffer = [];
    }

    readline.cursorTo(process.stdout, 0, 0);
    readline.clearScreenDown(process.stdout);
    process.stdout.write(lines.join('\n'));
  }

  async run(options = {}) {
    this._uploaders = new Map();
    const interval = setInterval(() => this.render(), 500);
    this.renderTimer = interval;

    try {
      while (true) {
        const toRun = this.tasks
          .filter(t => t.status === 'queued')
          .slice(0, Math.max(0, MAX_ACTIVE_TASKS - this.tasks.filter(t => ['uploading','initializing','merging'].includes(t.status)).length));

        if (toRun.length === 0 && this.tasks.every(t => t.status === 'completed' || t.status === 'failed')) break;

        for (const task of toRun) {
          const uploader = new TaskUploader(task, {
            conflictAction: options.conflictAction || PARAM_CONFLICT_ACTIONS.ASK,
            log: (msg) => { this.reasonsBuffer.push(`[${path.basename(task.filePath)}] ${msg}`); this.save(); },
            onStateChange: (t) => { this.save(); }
          });
          this._uploaders.set(task.id, uploader);
          uploader.upload().then(() => {
            this._uploaders.delete(task.id);
            this.save();
          });
          await new Promise(r => setTimeout(r, 200));
        }
        await new Promise(r => setTimeout(r, 1000));
      }
    } finally {
      clearInterval(interval);
      this.render();
    }
  }
}

async function main() {
  const args = process.argv.slice(2);
  const opts = { chunkSize: DEFAULT_CHUNK_SIZE, concurrency: DEFAULT_CONCURRENCY, conflictAction: PARAM_CONFLICT_ACTIONS.ASK };
  const files = [];

  for (let i = 0; i < args.length; i++) {
    const a = args[i];
    if (a === '--chunk' || a === '-c') { opts.chunkSize = parseInt(args[++i]) * 1024 * 1024; }
    else if (a === '--concurrency' || a === '-j') { opts.concurrency = parseInt(args[++i]); }
    else if (a === '--keep-old') { opts.conflictAction = PARAM_CONFLICT_ACTIONS.KEEP_OLD; }
    else if (a === '--restart') { opts.conflictAction = PARAM_CONFLICT_ACTIONS.RESTART; }
    else if (a === '--list' || a === '-l') {
      const q = loadQueue();
      console.log(`队列中任务: ${q.length}`);
      q.forEach(t => console.log(`  [${t.status}] ${t.filePath}`));
      process.exit(0);
    } else if (a === '--clear-queue') {
      atomicWriteJsonSync(QUEUE_FILE, []);
      console.log('队列已清空');
      process.exit(0);
    } else if (a === '--help' || a === '-h') {
      console.log(`用法: node client.js [选项] <文件1> [文件2] ...
选项:
  -c, --chunk N        分片大小MB (默认5)
  -j, --concurrency N  每个任务初始并发数 (默认3，安全上限${SAFE_MAX_INITIAL})
      --keep-old       参数冲突时沿用旧参数
      --restart        参数冲突时重新开始
  -l, --list           查看当前队列
      --clear-queue    清空队列（不删除已上传分片）

示例:
  node client.js file1.zip file2.iso
  node client.js -c 10 -j 4 ./big.mp4
  node client.js -l`);
      process.exit(0);
    } else {
      files.push(a);
    }
  }

  if (files.length === 0) {
    const q = loadQueue();
    if (q.length === 0) {
      console.log('没有文件需要上传，用 --help 查看用法');
      process.exit(1);
    }
  }

  const queue = new TaskQueue();
  if (files.length > 0) {
    const added = queue.addTasks(files, opts);
    if (added.length === 0) {
      console.log('没有有效的文件可添加');
      process.exit(1);
    }
  } else {
    const existing = loadQueue();
    queue.tasks = existing;
  }

  console.log(`\n 服务端: ${SERVER_URL}`);
  console.log(` 并发上限(每个任务): ${MAX_CONCURRENCY}，安全初始上限: ${SAFE_MAX_INITIAL}`);
  console.log(` 同时运行任务数: ${MAX_ACTIVE_TASKS}`);
  console.log('');

  process.on('SIGINT', () => {
    console.log('\n\n  已中断，进度已保存。下次启动时未完成的任务将自动续传。');
    process.exit(0);
  });

  await queue.run({ conflictAction: opts.conflictAction });

  console.log('\n');
  const doneCount = queue.tasks.filter(t => t.status === 'completed').length;
  const failCount = queue.tasks.filter(t => t.status === 'failed').length;
  if (failCount === 0) {
    console.log(`✅ 全部完成！成功 ${doneCount} 个`);
  } else {
    console.log(`🏁 完成: ${doneCount} 成功, ${failCount} 失败`);
    console.log(`   失败任务仍在队列中，修复问题后重新运行 client.js 将自动重试`);
    process.exitCode = 1;
  }
}

if (require.main === module) { main(); }

module.exports = {
  TaskUploader, TaskQueue, EnhancedConcurrencyController,
  md5File, md5Buffer, PARAM_CONFLICT_ACTIONS,
  loadQueue, saveQueue, removeProgress
};
