const express = require('express');
const multer = require('multer');
const cors = require('cors');
const fs = require('fs');
const path = require('path');
const crypto = require('crypto');

const app = express();
const PORT = process.env.PORT || 3001;

const UPLOAD_DIR = path.join(__dirname, 'uploads');
const MERGED_DIR = path.join(__dirname, 'merged');
const METADATA_DIR = path.join(__dirname, 'metadata');

[UPLOAD_DIR, MERGED_DIR, METADATA_DIR].forEach(dir => {
  if (!fs.existsSync(dir)) fs.mkdirSync(dir, { recursive: true });
});

const fileLocks = new Map();

function getFileLock(fileId) {
  if (!fileLocks.has(fileId)) {
    fileLocks.set(fileId, { locked: false, queue: [] });
  }
  return fileLocks.get(fileId);
}

async function acquireLock(fileId) {
  const lock = getFileLock(fileId);
  return new Promise(resolve => {
    if (!lock.locked) {
      lock.locked = true;
      resolve();
    } else {
      lock.queue.push(resolve);
    }
  });
}

function releaseLock(fileId) {
  const lock = getFileLock(fileId);
  if (lock.queue.length > 0) {
    const next = lock.queue.shift();
    next();
  } else {
    lock.locked = false;
  }
}

function getMetadataPath(fileId) {
  return path.join(METADATA_DIR, `${fileId}.json`);
}

function loadMetadata(fileId) {
  const metaPath = getMetadataPath(fileId);
  if (fs.existsSync(metaPath)) {
    try {
      return JSON.parse(fs.readFileSync(metaPath, 'utf-8'));
    } catch (e) {
      return null;
    }
  }
  return null;
}

function saveMetadataSync(fileId, metadata) {
  const metaPath = getMetadataPath(fileId);
  const tmpPath = metaPath + '.tmp';
  const fd = fs.openSync(tmpPath, 'w');
  fs.writeSync(fd, JSON.stringify(metadata, null, 2));
  fs.fsyncSync(fd);
  fs.closeSync(fd);
  fs.renameSync(tmpPath, metaPath);
}

function getChunkPath(fileId, chunkIndex) {
  return path.join(UPLOAD_DIR, `${fileId}_chunk_${chunkIndex}`);
}

app.use(cors());
app.use(express.json({ limit: '10mb' }));

const storage = multer.memoryStorage();
const upload = multer({ storage, limits: { fileSize: 100 * 1024 * 1024 } });

app.post('/api/init', async (req, res) => {
  const { fileId, fileName, fileSize, chunkSize, totalChunks, fileHash } = req.body;

  if (!fileId || !fileName || !fileSize || !chunkSize || !totalChunks || !fileHash) {
    return res.status(400).json({ error: '缺少必要参数' });
  }

  await acquireLock(fileId);
  try {
    let metadata = loadMetadata(fileId);
    if (metadata && metadata.status === 'completed') {
      return res.json({
        message: '文件已上传完成',
        uploadedChunks: metadata.uploadedChunks,
        totalChunks: metadata.totalChunks,
        status: 'completed'
      });
    }

    if (!metadata) {
      metadata = {
        fileId,
        fileName,
        fileSize,
        chunkSize,
        totalChunks,
        fileHash,
        uploadedChunks: [],
        chunkHashes: {},
        status: 'uploading',
        createdAt: Date.now()
      };
      saveMetadataSync(fileId, metadata);
    }

    res.json({
      uploadedChunks: metadata.uploadedChunks,
      totalChunks: metadata.totalChunks,
      status: metadata.status
    });
  } finally {
    releaseLock(fileId);
  }
});

app.get('/api/status/:fileId', async (req, res) => {
  const { fileId } = req.params;
  const metadata = loadMetadata(fileId);

  if (!metadata) {
    return res.status(404).json({ error: '文件不存在' });
  }

  res.json({
    uploadedChunks: metadata.uploadedChunks,
    totalChunks: metadata.totalChunks,
    status: metadata.status,
    fileName: metadata.fileName,
    fileSize: metadata.fileSize
  });
});

app.post('/api/upload', upload.single('chunk'), async (req, res) => {
  const { fileId, chunkIndex, chunkHash } = req.body;
  const chunkData = req.file;

  if (!fileId || chunkIndex === undefined || !chunkHash || !chunkData) {
    return res.status(400).json({ error: '缺少必要参数' });
  }

  const idx = parseInt(chunkIndex);
  await acquireLock(fileId);
  try {
    const metadata = loadMetadata(fileId);
    if (!metadata) {
      return res.status(404).json({ error: '请先初始化上传' });
    }
    if (metadata.status === 'completed') {
      return res.json({ message: '分片已存在', skipped: true });
    }

    if (metadata.uploadedChunks.includes(idx)) {
      return res.json({ message: '分片已存在', skipped: true });
    }

    const computedHash = crypto.createHash('md5').update(chunkData.buffer).digest('hex');
    if (computedHash !== chunkHash) {
      return res.status(400).json({ error: '分片校验失败，hash不匹配' });
    }

    const chunkPath = getChunkPath(fileId, idx);
    const tmpPath = chunkPath + '.tmp';
    const fd = fs.openSync(tmpPath, 'w');
    fs.writeSync(fd, chunkData.buffer);
    fs.fsyncSync(fd);
    fs.closeSync(fd);
    fs.renameSync(tmpPath, chunkPath);

    metadata.uploadedChunks.push(idx);
    metadata.uploadedChunks.sort((a, b) => a - b);
    metadata.chunkHashes[idx] = chunkHash;
    saveMetadataSync(fileId, metadata);

    res.json({
      message: '分片上传成功',
      chunkIndex: idx,
      uploadedCount: metadata.uploadedChunks.length,
      totalChunks: metadata.totalChunks
    });
  } catch (err) {
    console.error('Upload error:', err);
    res.status(500).json({ error: err.message });
  } finally {
    releaseLock(fileId);
  }
});

app.post('/api/merge', async (req, res) => {
  const { fileId } = req.body;
  if (!fileId) {
    return res.status(400).json({ error: '缺少fileId' });
  }

  await acquireLock(fileId);
  try {
    const metadata = loadMetadata(fileId);
    if (!metadata) {
      return res.status(404).json({ error: '文件不存在' });
    }

    if (metadata.uploadedChunks.length !== metadata.totalChunks) {
      return res.status(400).json({
        error: '分片不完整',
        uploaded: metadata.uploadedChunks.length,
        total: metadata.totalChunks
      });
    }

    const mergedPath = path.join(MERGED_DIR, metadata.fileName);
    const tmpMergedPath = mergedPath + '.tmp';
    const writeStream = fs.createWriteStream(tmpMergedPath);
    const hash = crypto.createHash('md5');

    for (let i = 0; i < metadata.totalChunks; i++) {
      const chunkPath = getChunkPath(fileId, i);
      if (!fs.existsSync(chunkPath)) {
        writeStream.end();
        fs.unlinkSync(tmpMergedPath);
        return res.status(500).json({ error: `分片${i}文件丢失` });
      }

      const chunkBuffer = fs.readFileSync(chunkPath);
      const chunkHash = crypto.createHash('md5').update(chunkBuffer).digest('hex');
      if (chunkHash !== metadata.chunkHashes[i]) {
        writeStream.end();
        fs.unlinkSync(tmpMergedPath);
        return res.status(500).json({ error: `分片${i}校验失败，数据可能已损坏` });
      }

      hash.update(chunkBuffer);
      await new Promise((resolve, reject) => {
        writeStream.write(chunkBuffer, err => err ? reject(err) : resolve());
      });
    }

    await new Promise(resolve => writeStream.end(resolve));
    const finalHash = hash.digest('hex');

    if (finalHash !== metadata.fileHash) {
      fs.unlinkSync(tmpMergedPath);
      return res.status(500).json({
        error: '整体文件校验失败',
        expected: metadata.fileHash,
        actual: finalHash
      });
    }

    fs.renameSync(tmpMergedPath, mergedPath);

    metadata.status = 'completed';
    metadata.mergedAt = Date.now();
    metadata.mergedPath = mergedPath;
    saveMetadataSync(fileId, metadata);

    for (let i = 0; i < metadata.totalChunks; i++) {
      const chunkPath = getChunkPath(fileId, i);
      if (fs.existsSync(chunkPath)) {
        fs.unlinkSync(chunkPath);
      }
    }

    res.json({
      message: '合并成功',
      fileName: metadata.fileName,
      fileSize: metadata.fileSize,
      filePath: mergedPath,
      fileHash: finalHash
    });
  } catch (err) {
    console.error('Merge error:', err);
    res.status(500).json({ error: err.message });
  } finally {
    releaseLock(fileId);
  }
});

app.listen(PORT, () => {
  console.log(`文件传输服务端已启动: http://localhost:${PORT}`);
  console.log(`上传目录: ${UPLOAD_DIR}`);
  console.log(`合并目录: ${MERGED_DIR}`);
  console.log(`元数据目录: ${METADATA_DIR}`);
});
