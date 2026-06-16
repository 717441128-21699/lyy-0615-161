const axios = require('axios');
const fs = require('fs');
const path = require('path');

const SERVER_URL = process.env.SERVER_URL || 'http://localhost:3001';

function fmtBytes(b) {
  if (!b) return '0 B';
  if (b < 1024) return b + ' B';
  if (b < 1048576) return (b / 1024).toFixed(1) + ' KB';
  if (b < 1073741824) return (b / 1048576).toFixed(1) + ' MB';
  return (b / 1073741824).toFixed(2) + ' GB';
}

async function cmdStats() {
  const r = await axios.get(`${SERVER_URL}/api/admin/stats`);
  const d = r.data;
  console.log('═══════════════════════════════════════');
  console.log('  服务端存储统计');
  console.log('═══════════════════════════════════════');
  console.log(`  总任务数: ${d.totalTasks}`);
  console.log(`  按状态:`);
  Object.entries(d.byStatus || {}).forEach(([k, v]) => console.log(`    ${k.padEnd(12)}: ${v}`));
  console.log('');
  console.log(`  目录实际占用:`);
  console.log(`    分片目录:  ${fmtBytes(d.uploadsDirBytes)}`);
  console.log(`    合并目录:  ${fmtBytes(d.mergedDirBytes)}`);
  console.log(`    元数据目录: ${fmtBytes(d.metadataDirBytes)}`);
  console.log(`    合计:      ${fmtBytes(d.uploadsDirBytes + d.mergedDirBytes + d.metadataDirBytes)}`);
  console.log('');
  console.log(`  任务计算占用:`);
  console.log(`    分片占用:  ${fmtBytes(d.computedBytes.chunksTotalBytes)}`);
  console.log(`    完整文件:  ${fmtBytes(d.computedBytes.mergedTotalBytes)}`);
  console.log(`    合计:      ${fmtBytes(d.computedBytes.total)}`);
  console.log('');
}

async function cmdList(status) {
  const url = status
    ? `${SERVER_URL}/api/admin/tasks?status=${encodeURIComponent(status)}`
    : `${SERVER_URL}/api/admin/tasks`;
  const r = await axios.get(url);
  const { count, tasks } = r.data;
  console.log(`任务列表: ${count} 个${status ? ' (过滤: ' + status + ')' : ''}`);
  console.log('─'.repeat(120));
  console.log(
    '  ID前8位   状态       进度        文件大小      占用        文件名'
  );
  console.log('─'.repeat(120));
  for (const t of tasks) {
    const prog = `${String(t.uploadedChunks.length).padStart(3)}/${String(t.totalChunks).padStart(3)}`;
    const pct = ((t.uploadedChunks.length / t.totalChunks) * 100).toFixed(0).padStart(3) + '%';
    const name = t.fileName.length > 40 ? t.fileName.slice(0, 37) + '...' : t.fileName.padEnd(40);
    console.log(
      `  ${t.fileId.slice(0, 8)}  ${t.status.padEnd(10)} ${prog} ${pct}  ${fmtBytes(t.fileSize).padStart(8)}  ${fmtBytes(t.totalBytesUsed).padStart(8)}  ${name}`
    );
  }
  console.log('');
}

async function cmdShow(fileId) {
  const r = await axios.get(`${SERVER_URL}/api/admin/task/${fileId}`);
  const t = r.data;
  console.log('═══════════════════════════════════════');
  console.log(`  任务详情: ${t.fileId}`);
  console.log('═══════════════════════════════════════');
  console.log(`  文件名:     ${t.fileName}`);
  console.log(`  状态:       ${t.status}`);
  console.log(`  文件大小:   ${fmtBytes(t.fileSize)}`);
  console.log(`  分片大小:   ${fmtBytes(t.chunkSize)}`);
  console.log(`  总分片:     ${t.totalChunks}`);
  console.log(`  已上传:     ${t.uploadedChunks.length}`);
  console.log(`  缺失分片:   ${t.missingChunks}`);
  console.log(`  分片占用:   ${fmtBytes(t.chunksTotalBytes)}`);
  console.log(`  合并后路径: ${t.mergedPath || '(未合并)'}`);
  console.log(`  文件MD5:    ${t.fileHash}`);
  console.log(`  创建时间:   ${new Date(t.createdAt).toLocaleString()}`);
  if (t.mergedAt) console.log(`  合并时间:   ${new Date(t.mergedAt).toLocaleString()}`);
  if (t.chunks && t.chunks.length <= 20) {
    console.log(`  分片状态 (共${t.chunks.length}):`);
    for (const c of t.chunks) {
      const mark = c.exists ? '✓' : '✗';
      console.log(`    #${String(c.index).padStart(3)} ${mark} ${c.exists ? fmtBytes(c.size) : '缺失'}`);
    }
  } else if (t.chunks) {
    const exist = t.chunks.filter(c => c.exists).length;
    console.log(`  分片状态: ${exist}/${t.chunks.length} 存在（分片数过多，不逐一显示）`);
  }
  console.log('');
}

async function cmdDelete(fileId, removeMerged) {
  const qs = removeMerged ? '?removeMerged=true' : '';
  const r = await axios.delete(`${SERVER_URL}/api/admin/task/${fileId}${qs}`);
  const d = r.data;
  console.log(`✓ 任务 ${fileId.slice(0, 8)} 已清理`);
  console.log(`  删除分片:     ${d.removedChunks} 个 (${fmtBytes(d.removedChunkBytes)})`);
  if (d.removedMerged) console.log(`  已删除合并文件: ${fmtBytes(d.removedMergedBytes)}`);
  console.log(`  总共释放:     ${fmtBytes(d.totalRemovedBytes)}`);
}

async function cmdCleanup(days, dryRun) {
  const qs = [
    days !== undefined ? `days=${days}` : null,
    dryRun ? 'dryRun=true' : null
  ].filter(Boolean).join('&');
  const r = await axios.delete(`${SERVER_URL}/api/admin/cleanup${qs ? '?' + qs : ''}`);
  const d = r.data;
  console.log(`${dryRun ? '[预演] ' : ''}清理完成`);
  console.log(`  截止日期:   ${new Date(Date.parse(d.cutoffDate)).toLocaleString()}`);
  console.log(`  清理任务:   ${d.removedTasks} 个`);
  console.log(`  删除分片:   ${d.removedChunks} 个`);
  console.log(`  释放空间:   ${fmtBytes(d.freedBytes)}`);
  if (d.tasks.length > 0) {
    console.log(`  任务列表:`);
    for (const t of d.tasks) {
      console.log(`    - ${t.fileId.slice(0, 8)} [${t.status}] ${t.fileName} (${t.chunks}分片, ${fmtBytes(t.bytes)})`);
    }
  }
}

async function main() {
  const args = process.argv.slice(2);
  const cmd = args[0];

  try {
    switch (cmd) {
      case 'stats':
      case 's':
        await cmdStats();
        break;
      case 'list':
      case 'ls':
      case 'l':
        await cmdList(args[1]);
        break;
      case 'show':
      case 'view':
      case 'v':
        if (!args[1]) { console.error('用法: node admin.js show <fileId>'); process.exit(1); }
        await cmdShow(args[1]);
        break;
      case 'delete':
      case 'rm':
      case 'd':
        if (!args[1]) { console.error('用法: node admin.js delete <fileId> [--all]'); process.exit(1); }
        await cmdDelete(args[1], args.includes('--all'));
        break;
      case 'cleanup':
      case 'c': {
        const daysIdx = args.findIndex(a => /^\d+$/.test(a));
        const days = daysIdx >= 0 ? parseInt(args[daysIdx]) : undefined;
        const dryRun = args.includes('--dry-run') || args.includes('-n');
        await cmdCleanup(days, dryRun);
        break;
      }
      case 'help':
      case '-h':
      case '--help':
      default:
        console.log(`服务端任务管理工具

用法: node admin.js <命令> [参数]

命令:
  stats, s                 查看存储和任务统计
  list, ls [status]        列出任务 (可选过滤状态: uploading/completed)
  show, view <fileId>      查看某个任务的详情
  delete, rm <fileId>      删除任务（仅分片和元数据）
           [--all]         同时删除已合并的文件
  cleanup [days]           清理旧任务（默认7天前完成的）
          [-n, --dry-run]  仅预览不实际删除

环境变量:
  SERVER_URL               服务端地址 (默认 http://localhost:3001)

示例:
  node admin.js stats
  node admin.js list uploading
  node admin.js show abc12345
  node admin.js rm abc12345 --all
  node admin.js cleanup 3 -n`);
        process.exit(cmd === 'help' || cmd === '-h' || cmd === '--help' ? 0 : 1);
    }
  } catch (err) {
    if (err.response) {
      console.error(`❌ 服务端错误 ${err.response.status}:`, err.response.data?.error || err.message);
    } else if (err.code === 'ECONNREFUSED') {
      console.error(`❌ 无法连接到服务端 ${SERVER_URL}`);
    } else {
      console.error('❌ 出错:', err.message);
    }
    process.exit(1);
  }
}

if (require.main === module) main();
