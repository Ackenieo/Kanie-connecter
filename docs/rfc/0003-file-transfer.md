# RFC 0003：云端文件流传输与暂存续传通道

- **提议 Agent**：coordinator
- **影响目录与角色**：`contracts/`（coordinator）· `cloud/xfer/`、`deploy/migrations/`（storage）· `cloud/broker/`、`cloud/imgw/`、`cmd/meshd/` · `machine/wsclient/`、`machine/daemon/`、`cli/`
- **动机**：WebSocket 仅允许小帧（`<= 256 KiB`），`/git/` 仅覆盖工作区受控源码；需要与 Git 通道正交的大文件断点续传与跨机投递能力。
- **拟议变更**：
  - 数据面完全走 HTTP `/v1/xfer/{id}`：32 KiB 流式读写、专用 3 并发信号量（与 `/git/` 隔离）、可配令牌桶限速（默认 `8 MiB/s`）、单文件上限 `512 MiB`、内容寻址 `<RootDir>/blobs/<sha256>` 暂存（总配额 `4 GiB`、TTL `24h` 按最旧淘汰）。
  - 断点续传：上传 `HEAD` 查 `X-Mesh-Received-Bytes` + `PUT` 带 `X-Mesh-Offset` 与 `X-Mesh-Final`；下载 `GET` 原生 `Range`/`206 Partial Content`，全程端到端 SHA-256 校验，落盘先写 `.meshpart` 后原子 `Rename`。
  - 控制与凭证：`0006_transfers.sql` 仅落盘 `15m` 短效 Upload/Download Grant 的 SHA-256 哈希；WS 仅走 `xfer.offer`/`xfer.done` 轻帧。
  - 入口：Agent 工具 `mesh_file_push`/`mesh_file_pull`（加入 `LocalMeshTools`，兼容 `OriginLocal`/`OriginTask`）、`meshctl file put|get|ls`、Telegram 文档自动暂存与 `/push`（`<= 50 MiB` 回传）。
- **兼容性与迁移**：新增 `0006_transfers.sql` 幂等迁移，现有 `/git/` 与控制面无破坏性变更；`cloud/xfer` 不 import 任何其他 `cloud/*` 包。
