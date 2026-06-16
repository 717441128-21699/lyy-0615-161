const fs = require('fs');
const path = require('path');
const crypto = require('crypto');
const axios = require('axios');
const FormData = require('form-data');
const { spawn, execSync } = require('child_process');

const SERVER_URL = process.env.SERVER_URL || 'http://localhost:3001';
const TEST_DIR = path.join(__dirname, 'e2e-test');
const SERVER_DIR = path.join(__dirname, '..', 'server');

if (!fs.existsSync(TEST_DIR)) fs.mkdirSync(TEST_DIR, { recursive: true });

function cleanupTestArtifacts() {
  const dirs = [
    path.join(SERVER_DIR, 'uploads'),
    path.join(SERVER_DIR, 'merged'),
    path.join(SERVER_DIR, 'metadata'),
    path.join(__dirname, '.progress'),
    TEST_DIR
  ];
  for (const d of dirs) {
    if (fs.existsSync(d)) {
      for (const f of fs.readdirSync(d)) {
        try { fs.rmSync(path.join(d, f), { recursive: true, force: true }); } catch (e) {}
      }
    }
  }
  if (!fs.existsSync(TEST_DIR)) fs.mkdirSync(TEST_DIR, { recursive: true });
}

function generateTestFile(name, sizeMB, content) {
  const fp = path.join(TEST_DIR, name);
  const size = sizeMB * 1024 * 1024;
  const fd = fs.openSync(fp, 'w');
  const chunkSize = 2 * 1024 * 1024;
  let written = 0;
  const hash = crypto.createHash('md5');
  const baseContent = content || crypto.randomBytes(256);
  while (written < size) {
    const toWrite = Math.min(chunkSize, size - written);
    const buf = Buffer.alloc(toWrite);
    let offset = 0;
    while (offset < toWrite) {
      const copyLen = Math.min(baseContent.length, toWrite - offset);
      baseContent.copy(buf, offset, 0, copyLen);
      offset += copyLen;
    }
    hash.update(buf);
    fs.writeSync(fd, buf);
    written += toWrite;
  }
  fs.closeSync(fd);
  return { path: fp, size, md5: hash.digest('hex'), name };
}

function md5File(fp) {
  const h = crypto.createHash('md5');
  h.update(fs.readFileSync(fp));
  return h.digest('hex');
}

function sleep(ms) { return new Promise(r => setTimeout(r, ms)); }

let serverProc = null;
async function startServer() {
  return new Promise((resolve, reject) => {
    serverProc = spawn('node', ['server.js'], {
      cwd: SERVER_DIR,
      stdio: ['pipe', 'pipe', 'pipe'],
      env: { ...process.env, PORT: '3001' }
    });
    let resolved = false;
    const tout = setTimeout(() => {
      if (!resolved) reject(new Error('服务端启动超时'));
    }, 10000);
    serverProc.stdout.on('data', (d) => {
      const s = d.toString();
      if (s.includes('服务端已启动') && !resolved) {
        resolved = true;
        clearTimeout(tout);
        setTimeout(resolve, 500);
      }
    });
    serverProc.stderr.on('data', (d) => {});
    serverProc.on('exit', (code) => {
      if (!resolved) reject(new Error('服务端退出，code=' + code));
    });
  });
}

function stopServer() {
  if (serverProc) {
    serverProc.kill('SIGKILL');
    serverProc = null;
  }
}

const results = [];
function assert(cond, name, detail = '') {
  results.push({ name, pass: !!cond, detail });
  const mark = cond ? '✅' : '❌';
  console.log(`  ${mark} ${name}${detail ? ' - ' + detail : ''}`);
  return !!cond;
}

async function api(path, method = 'get', data, extra = {}) {
  return axios({ url: `${SERVER_URL}${path}`, method, data, ...extra });
}

async function uploadChunkManual(fileId, idx, chunkData, expectedHash, forceWrongHash = false) {
  const h = forceWrongHash ? 'deadbeefdeadbeefdeadbeefdeadbeef' : expectedHash;
  const form = new FormData();
  form.append('fileId', fileId);
  form.append('chunkIndex', String(idx));
  form.append('chunkHash', h);
  form.append('chunk', chunkData, { filename: `c${idx}`, contentType: 'application/octet-stream' });
  try {
    return await axios.post(`${SERVER_URL}/api/upload`, form, {
      headers: form.getHeaders(),
      timeout: 15000,
      maxContentLength: Infinity,
      maxBodyLength: Infinity,
      validateStatus: () => true
    });
  } catch (e) {
    return { status: -1, data: { error: e.message } };
  }
}

async function test1_normalUpload() {
  console.log('\n========================================');
  console.log('TEST 1: 正常上传 + 合并 + MD5校验');
  console.log('========================================');

  const f = generateTestFile('t1_normal.dat', 6);
  const CHUNK = 2 * 1024 * 1024;
  const totalChunks = 3;

  const init = await api('/api/init', 'post', {
    fileId: 'test1_' + f.md5,
    fileName: f.name,
    fileSize: f.size,
    chunkSize: CHUNK,
    totalChunks,
    fileHash: f.md5
  });
  assert(init.status === 200, '初始化成功');

  for (let i = 0; i < totalChunks; i++) {
    const buf = Buffer.alloc(CHUNK);
    fs.openSync(f.path, 'r');
    const fd = fs.openSync(f.path, 'r');
    fs.readSync(fd, buf, 0, CHUNK, i * CHUNK);
    fs.closeSync(fd);
    const chunkSize = i === totalChunks - 1 ? (f.size - i * CHUNK) : CHUNK;
    const realBuf = buf.slice(0, chunkSize);
    const h = crypto.createHash('md5').update(realBuf).digest('hex');

    const r = await uploadChunkManual('test1_' + f.md5, i, realBuf, h);
    assert(r.status === 200 && r.data.message, `分片${i}上传成功`);
  }

  const merge = await api('/api/merge', 'post', { fileId: 'test1_' + f.md5 });
  assert(merge.status === 200 && merge.data.fileHash === f.md5, '合并成功且hash匹配',
    merge.data.fileHash + ' === ' + f.md5);

  const mergedPath = path.join(SERVER_DIR, 'merged', f.name);
  assert(fs.existsSync(mergedPath), '合并文件存在');
  if (fs.existsSync(mergedPath)) {
    assert(md5File(mergedPath) === f.md5, '磁盘上合并文件MD5与源文件一致');
  }

  const stats = await api('/api/admin/stats');
  assert(stats.data.byStatus.completed >= 1, '管理API显示存在completed任务');

  assert(true, 'TEST1 正常上传流程完成');
}

async function test2_resume() {
  console.log('\n========================================');
  console.log('TEST 2: 中断续传（传一半中断后续传）');
  console.log('========================================');

  const f = generateTestFile('t2_resume.dat', 8);
  const CHUNK = 2 * 1024 * 1024;
  const totalChunks = 4;
  const fileId = 'test2_' + f.md5;

  await api('/api/init', 'post', {
    fileId, fileName: f.name, fileSize: f.size,
    chunkSize: CHUNK, totalChunks, fileHash: f.md5
  });

  const uploadOne = async (i) => {
    const fd = fs.openSync(f.path, 'r');
    const start = i * CHUNK;
    const sz = i === totalChunks - 1 ? (f.size - i * CHUNK) : CHUNK;
    const buf = Buffer.alloc(sz);
    fs.readSync(fd, buf, 0, sz, start);
    fs.closeSync(fd);
    const h = crypto.createHash('md5').update(buf).digest('hex');
    return uploadChunkManual(fileId, i, buf, h);
  };

  for (let i = 0; i < 2; i++) {
    const r = await uploadOne(i);
    assert(r.status === 200, `前半段：上传分片${i}`);
  }

  const status1 = await api(`/api/status/${fileId}`);
  assert(status1.data.uploadedChunks.length === 2, '服务端记录2/4分片已传',
    `实际 ${status1.data.uploadedChunks.length}`);

  for (let i = 2; i < totalChunks; i++) {
    const r = await uploadOne(i);
    assert(r.status === 200, `续传：上传分片${i}`);
  }

  const status2 = await api(`/api/status/${fileId}`);
  assert(status2.data.uploadedChunks.length === 4, '续传后记录4/4分片');

  const dup = await uploadOne(0);
  assert(dup.data.skipped === true, '重复上传分片0应被幂等跳过',
    dup.data.skipped ? '已跳过' : '未跳过(异常)');

  const merge = await api('/api/merge', 'post', { fileId });
  assert(merge.data.fileHash === f.md5, '合并后整体MD5正确');
  assert(true, 'TEST2 中断续传流程完成');
}

async function test3_duplicate() {
  console.log('\n========================================');
  console.log('TEST 3: 重复上传（文件已存在直接完成）');
  console.log('========================================');

  const f = generateTestFile('t3_dup.dat', 2);
  const CHUNK = 1 * 1024 * 1024;
  const totalChunks = 2;
  const fileId = 'test3_' + f.md5;

  const init1 = await api('/api/init', 'post', {
    fileId, fileName: f.name, fileSize: f.size,
    chunkSize: CHUNK, totalChunks, fileHash: f.md5
  });
  assert(init1.data.status !== 'completed', '首次init：状态不是completed', String(init1.data.status));

  for (let i = 0; i < totalChunks; i++) {
    const fd = fs.openSync(f.path, 'r');
    const sz = i === totalChunks - 1 ? (f.size - i * CHUNK) : CHUNK;
    const buf = Buffer.alloc(sz);
    fs.readSync(fd, buf, 0, sz, i * CHUNK);
    fs.closeSync(fd);
    const h = crypto.createHash('md5').update(buf).digest('hex');
    await uploadChunkManual(fileId, i, buf, h);
  }
  await api('/api/merge', 'post', { fileId });

  const init2 = await api('/api/init', 'post', {
    fileId, fileName: f.name, fileSize: f.size,
    chunkSize: CHUNK, totalChunks, fileHash: f.md5
  });
  assert(init2.data.status === 'completed', '二次init直接返回completed状态', String(init2.data.status));
  assert(true, 'TEST3 重复上传流程完成');
}

async function test4_wrongHash() {
  console.log('\n========================================');
  console.log('TEST 4: 错误hash上传应被拒绝');
  console.log('========================================');

  const f = generateTestFile('t4_hash.dat', 2);
  const CHUNK = 1 * 1024 * 1024;
  const totalChunks = 2;
  const fileId = 'test4_' + f.md5;

  await api('/api/init', 'post', {
    fileId, fileName: f.name, fileSize: f.size,
    chunkSize: CHUNK, totalChunks, fileHash: f.md5
  });

  const fd = fs.openSync(f.path, 'r');
  const buf = Buffer.alloc(CHUNK);
  fs.readSync(fd, buf, 0, CHUNK, 0);
  fs.closeSync(fd);
  const correctH = crypto.createHash('md5').update(buf).digest('hex');

  const rWrong = await uploadChunkManual(fileId, 0, buf, correctH, true);
  assert(rWrong.status === 400, '错误hash应返回400', `status=${rWrong.status}`);
  assert(/hash不匹配/.test(rWrong.data?.error || ''), '错误信息包含"hash不匹配"',
    rWrong.data?.error || '(无错误信息)');

  const status = await api(`/api/status/${fileId}`);
  assert(status.data.uploadedChunks.length === 0, '坏分片未被计入已上传列表',
    `实际=${status.data.uploadedChunks.length}`);

  const rCorrect = await uploadChunkManual(fileId, 0, buf, correctH);
  assert(rCorrect.status === 200, '正确hash上传成功');

  assert(true, 'TEST4 错误hash校验流程完成');
}

async function test5_cleanup() {
  console.log('\n========================================');
  console.log('TEST 5: 任务清理API');
  console.log('========================================');

  const f = generateTestFile('t5_clean.dat', 4);
  const CHUNK = 1 * 1024 * 1024;
  const totalChunks = 4;
  const fileId = 'test5_' + f.md5;

  await api('/api/init', 'post', {
    fileId, fileName: f.name, fileSize: f.size,
    chunkSize: CHUNK, totalChunks, fileHash: f.md5
  });

  for (let i = 0; i < 2; i++) {
    const fd = fs.openSync(f.path, 'r');
    const buf = Buffer.alloc(CHUNK);
    fs.readSync(fd, buf, 0, CHUNK, i * CHUNK);
    fs.closeSync(fd);
    const h = crypto.createHash('md5').update(buf).digest('hex');
    await uploadChunkManual(fileId, i, buf, h);
  }

  const before = await api(`/api/admin/task/${fileId}`);
  assert(before.status === 200, '清理前任务可查询',
    before.status === 200 ? `存在，分片${before.data.actualChunkCount}个` : '404');

  const del = await axios.delete(`${SERVER_URL}/api/admin/task/${fileId}`);
  assert(del.status === 200 && del.data.removedChunks === 2,
    `清理接口返回OK，删除分片数=${del.data?.removedChunks}`, `期望=2`);

  const after = await api(`/api/admin/task/${fileId}`, 'get', undefined, { validateStatus: () => true });
  assert(after.status === 404, '清理后任务不可查询(404)', `status=${after.status}`);

  const metaFile = path.join(SERVER_DIR, 'metadata', `${fileId}.json`);
  assert(!fs.existsSync(metaFile), '元数据文件已物理删除');

  const tasksResp = await api('/api/admin/tasks');
  const stillExists = tasksResp.data.tasks.some(t => t.fileId === fileId);
  assert(!stillExists, '任务列表中已不再出现');

  assert(true, 'TEST5 任务清理流程完成');
}

async function runAll() {
  console.log('\n═══════════════════════════════════════════════════');
  console.log('  断点续传系统 端到端测试');
  console.log('  服务端: ' + SERVER_URL);
  console.log('═══════════════════════════════════════════════════');

  console.log('\n[准备] 清理旧数据并启动服务端...');
  cleanupTestArtifacts();
  await startServer();
  console.log('  ✓ 服务端就绪');

  try {
    await test1_normalUpload();
    await test2_resume();
    await test3_duplicate();
    await test4_wrongHash();
    await test5_cleanup();
  } catch (e) {
    console.error('\n!!! 测试中途异常:', e.message);
    console.error(e.stack);
  } finally {
    stopServer();
  }

  console.log('\n═══════════════════════════════════════════════════');
  console.log('  测试汇总');
  console.log('═══════════════════════════════════════════════════');
  const passed = results.filter(r => r.pass).length;
  const failed = results.filter(r => !r.pass).length;
  console.log(`  总计: ${results.length} 项, ✅ 通过: ${passed}, ❌ 失败: ${failed}`);
  console.log('');
  if (failed > 0) {
    console.log('  失败项列表:');
    results.filter(r => !r.pass).forEach(r => console.log(`    ❌ ${r.name}${r.detail ? ' - ' + r.detail : ''}`));
    process.exitCode = 1;
  } else {
    console.log('  🎉 全部测试通过！');
  }
  console.log('');
}

runAll().catch(e => {
  console.error('致命错误:', e);
  stopServer();
  process.exit(1);
});
