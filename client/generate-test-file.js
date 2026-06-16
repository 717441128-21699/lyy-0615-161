const fs = require('fs');
const path = require('path');
const crypto = require('crypto');

const args = process.argv.slice(2);
const sizeMB = args[0] ? parseInt(args[0]) : 50;
const outputDir = args[1] || path.join(__dirname, 'test-files');

if (!fs.existsSync(outputDir)) {
  fs.mkdirSync(outputDir, { recursive: true });
}

const fileName = `test_${sizeMB}MB_${Date.now()}.dat`;
const filePath = path.join(outputDir, fileName);
const size = sizeMB * 1024 * 1024;

console.log(`正在生成测试文件: ${fileName} (${sizeMB} MB)`);

const fd = fs.openSync(filePath, 'w');
const chunkSize = 10 * 1024 * 1024;
let written = 0;
const hash = crypto.createHash('md5');

while (written < size) {
  const toWrite = Math.min(chunkSize, size - written);
  const buf = crypto.randomBytes(toWrite);
  hash.update(buf);
  fs.writeSync(fd, buf);
  written += toWrite;
  process.stdout.write(`\r已生成: ${(written / 1024 / 1024).toFixed(1)} MB`);
}
fs.closeSync(fd);

const fileHash = hash.digest('hex');
console.log(`\n✓ 文件已生成: ${filePath}`);
console.log(`  MD5: ${fileHash}`);
console.log(`  大小: ${(fs.statSync(filePath).size / 1024 / 1024).toFixed(2)} MB`);
