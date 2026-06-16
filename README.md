# 断点续传分片并发文件传输系统（增强版）

生产级可用的文件传输服务，支持多文件队列、断点续传、动态并发调节、服务端管理和端到端完整性校验。

---

## ✨ 功能总览

| 模块 | 功能 |
|------|------|
| **客户端** | 📂 多文件任务队列 + 终端UI显示（进度条/速度/ETA/状态）<br>💾 队列持久化，中途退出后重启自动续传<br>⚡ 增强版AIMD动态并发调节（安全钳制+调节原因可见）<br>🛡 参数一致性检查（分片大小/文件变动时明确提示+策略选择）<br>🧪 端到端测试脚本（5大主流程，32个断言点） |
| **服务端** | 🔒 三层并发写冲突防护（文件锁+临时文件+原子rename）<br>✅ 四级完整性校验（分片hash→重校验→流式整体hash→客户端比对）<br>📊 管理API（任务列表/状态过滤/占用统计/逐分片详情）<br>🧹 任务清理API（按fileId删除/批量按天清理/预演模式）<br>💻 CLI管理脚本（stats/list/show/delete/cleanup） |

---

## 🚀 快速开始

### 启动服务端

```bash
cd server
npm install
npm start          # 默认端口 3001
```
或双击 `start-server.bat`

### 上传文件

```bash
cd client
npm install
node client.js file1.zip file2.mp4 file3.iso        # 一次传多个，自动入队
node client.js -c 10 -j 4 big.dat                    # 10MB分片，每个任务初始4并发
node client.js                                       # 不带参数：继续运行队列中未完成的任务
node client.js -l                                    # 查看当前队列
node client.js --clear-queue                         # 清空队列
```

**选项说明**：
```
-c, --chunk N        分片大小MB (默认5)
-j, --concurrency N  每个任务初始并发 (默认3, 安全上限6, 硬上限10)
    --keep-old       参数冲突时沿用旧任务参数（不询问）
    --restart        参数冲突时强制重新开始（不询问）
-l, --list           查看队列
    --clear-queue    清空队列（不删除服务端已上传分片）
```

**Ctrl+C 中断**：所有未完成任务自动保存在 `client/.progress/queue.json`，下次运行不带文件参数时自动续传。

### 服务端管理

```bash
cd server
node admin.js stats                  # 存储和任务统计
node admin.js list                   # 所有任务
node admin.js list uploading         # 仅上传中
node admin.js show <fileId>          # 某任务详情（含逐分片状态）
node admin.js delete <fileId>        # 清理分片和元数据
node admin.js delete <fileId> --all  # 同时删除已合并文件
node admin.js cleanup 3 -n           # 预演清理3天前任务（不实际删除）
node admin.js cleanup 7              # 实际清理7天前任务
```

### 运行端到端测试

```bash
cd client
node e2e-tests.js
```

输出示例：
```
总计: 32 项, ✅ 通过: 32, ❌ 失败: 0
🎉 全部测试通过！
```

---

## 🔑 核心设计详解

### 一、多文件任务队列与终端UI

#### 队列持久化（防崩溃）
`client/.progress/queue.json` 保存所有未完成任务（queued/uploading/failed 状态），采用 **临时文件+fsync+原子rename** 写入，确保崩溃时不损坏。

每个文件还有独立进度文件 `{fileId}.json`（已上传分片数组+分片hash映射）。

#### 终端实时刷新
每500ms重绘整个屏幕（`readline.cursorTo + clearScreenDown`），每个文件显示：
```
文件名截断(28位)  状态图标  ████░░░░░░进度条  百分比  平均速度  ETA  并发数
```
屏幕底部额外显示**并发调节日志**（最近6条）。

#### 队列调度
同时最多运行 `MAX_ACTIVE_TASKS=2` 个上传任务，避免磁盘IO争抢；每个任务独立维护自己的并发数。

---

### 二、增强并发控制 (EnhancedConcurrencyController)

```
参数安全层 → 初始输入钳制到 [1, SAFE_MAX_INITIAL=6]
              超出时输出日志: "[xxx] 初始并发 999 超出安全范围[1,6]，已钳制为 6"

调节判断层 → 加性增触发条件（同时满足）：
              连续成功 max(4, current×2) 次
              平均RTT < 3000ms
              错误率 < 5%
              超时计数 = 0

           → 乘性减触发条件（任一满足）：
              出现超时
              连续出错 2 次
              错误率 > 20% 且 已上传 ≥ 5 分片

硬约束层 → 最终并发 clamp 到 [1, MAX_CONCURRENCY=10]
```

**调节原因可见**：每次变化都生成说明字符串，由UI渲染到屏幕底部。例如：
```
[big.zip] 并发 3→4 (加性增: RTT=185ms, 成功率=100%)
[photo.zip] 并发 5→2 (乘性减: 错误率 27% 超过阈值20%)
```

---

### 三、参数一致性检查

启动时对比本次参数与持久化参数，检测出以下变化：
- ❌ **文件内容/大小变** → 强制重新开始（旧分片hash对不上，传了也白传）
- ❌ **分片大小变** → 强制重新开始（无法合并不同切分边界）
- ⚠️ **文件名/路径变** → 询问用户（不影响上传逻辑）

交互式选择：
```
如何处理？[K=沿用旧任务(推荐), R=重新开始] : 
```
批处理场景用 `--keep-old` 或 `--restart` 标志跳过交互。

---

### 四、服务端管理API

| 方法 | 路径 | 说明 |
|------|------|------|
| GET | `/api/admin/tasks` | 所有任务（含占用空间）|
| GET | `/api/admin/tasks?status=uploading` | 按状态过滤 |
| GET | `/api/admin/stats` | 整体统计（目录大小+按状态计数）|
| GET | `/api/admin/task/:fileId` | 单个任务详情（逐分片存在/大小）|
| DELETE | `/api/admin/task/:fileId` | 删除分片+元数据 |
| DELETE | `/api/admin/task/:fileId?removeMerged=true` | 连合并文件一起删 |
| DELETE | `/api/admin/cleanup?days=7` | 批量清理7天前完成的 |
| DELETE | `/api/admin/cleanup?days=7&dryRun=true` | 仅预览 |

所有写操作都通过同一套 **fileId互斥锁** 保护，不会与并发上传产生竞态。

---

### 五、端到端测试覆盖（32个断言）

| 测试集 | 子断言数 | 覆盖内容 |
|--------|---------|---------|
| **TEST1 正常上传** | 9 | init→分片×3→合并hash匹配→磁盘MD5校验→管理API可见 |
| **TEST2 中断续传** | 9 | 传2/4中断→查服务端状态→续传后2→重复上传被幂等跳过→最终合并 |
| **TEST3 重复上传** | 3 | 首次init为uploading→合并后二次init直接completed |
| **TEST4 错误hash** | 5 | 假hash返回400且消息含"hash不匹配"→不计数→正确hash可继续 |
| **TEST5 任务清理** | 6 | 查存在→清理删2分片→查404→元数据物理删除→列表移除 |

测试脚本自管服务端生命周期：自动清理→起服务→跑测试→关服务→汇总。

---

## 📁 目录结构

```
161/
├── server/
│   ├── server.js              # 服务端（含上传+管理API）
│   ├── admin.js               # 服务端CLI管理脚本
│   ├── package.json
│   ├── uploads/               # 分片暂存（运行时生成）
│   ├── merged/                # 合并完成文件（运行时生成）
│   └── metadata/              # 任务元数据（运行时生成）
├── client/
│   ├── client.js              # 客户端（队列+UI+续传+并发调节）
│   ├── e2e-tests.js           # 端到端测试脚本（32项断言）
│   ├── generate-test-file.js  # 随机测试文件生成器
│   ├── package.json
│   ├── test-files/            # 生成的测试文件
│   └── .progress/             # 客户端进度（崩溃恢复用）
├── start-server.bat
├── start-client.bat
└── README.md
```

---

## 🔗 API 速查

### 上传流程 API
| 方法 | 路径 | 表单字段/Body |
|------|------|---------------|
| POST | `/api/init` | `{fileId, fileName, fileSize, chunkSize, totalChunks, fileHash}` |
| GET | `/api/status/:fileId` | - |
| POST | `/api/upload` | `multipart`: fileId, chunkIndex, chunkHash, chunk(binary) |
| POST | `/api/merge` | `{fileId}` |

### 管理 API
见上方「服务端管理API」表格。

---

## 🛡 完整性与可靠性保障清单

- [x] 原子写入（fsync+rename）防半写损坏
- [x] 逐分片上传前MD5校验防传输错误
- [x] 合并前逐分片重读MD5防磁盘静默损坏
- [x] 整体流式MD5 + 客户端fileHash双重比对
- [x] 不同并发任务间按fileId互斥
- [x] 同一分片并发上传的临时文件隔离
- [x] 参数冲突时提前告警而非合并不了才发现
- [x] 并发输入安全钳制，防止误传入999打挂服务端
- [x] 服务端逐任务清理API，避免测试残留
- [x] 客户端Ctrl+C优雅保存进度
- [x] 端到端5大主流程回归测试
