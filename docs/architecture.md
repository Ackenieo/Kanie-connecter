# Machine Mesh 架构与 2C2G 容量规范

## 1. 双通道拓扑

每台注册机器只向美国云端 `meshd` 建立出站连接（无需公网 IP / 端口映射）：

1. **控制与工具通道（`GET /v1/machine/connect` WebSocket）**：承载 `contracts.Envelope` JSON 帧（心跳、派单唤醒、抢单租约、流式进度、跨机 `mesh_machine_call`、档 2 动作确认请求、紧急停止 `kill`）。
2. **工作区数据通道（`/git/{project}.git` Smart-HTTP）**：承载内容寻址的文件块与不可变 Changeset 引用。机器端使用 `--filter=blob:none` 部分克隆 + `sparse-checkout`，跨机委派只传递 `ChangesetID` 与任务摘要，不直接传文件。

## 2. 2 核 2G 云端内存与 CPU 预算（50 人 / ~100 台机器 / ~20 并发任务）

| 组件 | 内存上限 | 关键手段 |
|---|---|---|
| Linux OS + 基础守护进程 | ~300 MiB | 最小化镜像，2 GiB Swap 仅作兜底 |
| PostgreSQL 16 | ~400 MiB | `shared_buffers=128MB`, `work_mem=4MB`, `max_connections=30`（见 `deploy/postgres-2c2g.conf`） |
| `meshd` 单进程 | ~200 MiB | `GOMEMLIMIT=300MiB`；不运行任何 LLM 或 Embedding 模型 |
| Git Pack 并发池 | <= 600 MiB | `cloud/vcs` 信号量限制全局最多 **3** 个并发 `upload-pack`/`receive-pack`；`pack.windowMemory=64m`, `pack.threads=1` |
| 页缓存与突发余量 | ~500 MiB | 审计日志按月分区淘汰；工具输出截断至 `<= 64 KiB` |

## 3. 50 人多用户安全不变量

1. **身份贯穿（`OnBehalfOf`）**：从 Telegram `/task` 创建任务起，`CreatedBy` 用户身份贯穿子任务委派、`mesh_machine_call`、Changeset 元数据与审计日志。
2. **双重授权（`contracts.AuthorizeCall`）**：机器 A 调用机器 B 的工具，必须同时满足：① 存在 `A -> B` 对该工具的 `PeerRule`；② 任务发起人本身拥有机器 B 的调度权限（防止借道机器 A 越权访问机器 B）；③ `Hop == 0`（严禁 `A -> B -> C` 传递调用）。
3. **确认卡片防冒领（`contracts.CanConfirm`）**：档 2 动作（如 `mesh_promote`）的 Telegram 确认按钮仅任务的 `CreatedBy` 或受影响机器的 `Owner` 可点击生效；连管理员也不能代批他人任务。
