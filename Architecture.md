# Architecture.md — 项目目录与文件功能索引

> 维护规则：仅用“一行一文件/目录”记录职责与关键入口；每个 Worktree 结束删除前，将 `.worktree/progress.md` 中的确定性结构变更合入本文件。

## 1. 运行形态与 2C2G 预算基线
- **拓扑**：`cmd/meshd`（2C2G 单进程，无 LLM，`GOMEMLIMIT=300MiB`）+ Postgres 16（`<= 400MiB`）+ 裸 Git（`<= 3` 并发 Pack，`<= 600MiB`） ↔ 机器端 `cmd/meshagent`（专用系统账户、无沙箱、出站 WebSocket + `/git/`）。

## 2. 目录与文件索引

### `contracts/` — 冻结契约层（协调者独占，仅依赖标准库）
- `contracts/ids.go`：实体前缀 ULID 生成与校验（`UserID`/`MachineID`/`TaskID`/`ProjectID` 等）及内容寻址 `ChangesetID`
- `contracts/errors.go`：线协议错误码 `*Error`；区分可重试（`machine_offline`/`unavailable`）与禁自动重放（`outcome_unknown`）
- `contracts/task.go`：任务状态转移表 `TaskTransitions`、租约栅栏 `Lease{Holder,Epoch}`、`OnLeaseExpiry`、输出字节上限常量
- `contracts/policy.go`：50 人权限纯函数（`CanDispatch`/`CheckSubmit`/`CheckDelegate`/`AuthorizeCall`/`CanConfirm`/`CanCancel`）
- `contracts/control.go`：`/v1/machine/connect` WebSocket `Envelope` 帧与控制消息定义
- `contracts/mcp.go`：暴露给权威 Agent 的 15 个本地与 `mesh_*` MCP 工具参数结构体及 JSON Schema（`ToolSpecs`）
- `contracts/workspace.go`：与底层 VCS 解耦的工作区接口 `Workspace` 与 `Promoter`
- `contracts/memory.go`：零 LLM 分作用域记忆接口 `Memory`（`user`/`machine`/`project`）与预算受限 `Brief`
- `contracts/im.go`：平台无关 IM 适配接口 `IM`（收消息、发消息、就地 `Edit`、确认卡片）
- `contracts/audit.go`：只追加审计事件 `AuditEvent` 与 `AuditSink`
- `contracts/services.go`：`Clock`、`Directory`/`DirectoryAdmin`、`TaskService`、`Broker` 服务接口
- `contracts/fakes/*.go`：全接口内存参考实现（并行开发桩与行为基线）
- `contracts/contracttest/suites.go`：真实模块必过的 4 套一致性测试（`RunDirectory`/`RunTaskService`/`RunWorkspace`/`RunMemory`）

### `cmd/` — 进程组装入口
- `cmd/meshd/main.go`：云端单二进制入口，注入各模块、`/healthz` 与租约过期清扫协程
- `cmd/meshagent/main.go`：机器端守护进程入口，加载本地工作区与 `daemon`
- `cmd/meshctl/main.go`：管理员与派单 CLI 入口，转调 `cli.Run`

### `cloud/` — 云端业务实现
- `cloud/identity/identity.go`：用户角色、Telegram `/bind` 一次性码、机器令牌哈希与吊销（待接 Postgres，P1）
- `cloud/broker/broker.go`：`/v1/machine/connect` WebSocket 会话管理、跨机 `mesh_machine_call` 转发与 Kill Switch（P1）
- `cloud/scheduler/scheduler.go`：任务队列、租约清扫循环 `RunLeaseSweeper`（待接 Postgres `SKIP LOCKED`，P1）
- `cloud/memory/memory.go`：记忆存储与 `Brief` 编译（待接 Postgres `tsvector` + `pg_trgm`，P1）
- `cloud/imgw/imgw.go`：Telegram 长轮询网关、5s 进度节流编辑与档 2 确认卡片超时控制（P3）
- `cloud/vcs/vcs.go`：`/git/` 裸仓库 Smart-HTTP 服务，内置 3 并发 Pack 信号量（待补只追加 Hook，P1）

### `machine/` & `cli/` — 机器端与命令行实现
- `machine/daemon/daemon.go`：出站 WebSocket 重连循环、心跳续租与本地 MCP Server 宿主（P1）
- `machine/provider/provider.go`：Claude Code / Codex CLI 会话接口 `Provider`/`Session`（Windows Job Object 进程树清理，P1）
- `machine/wsclient/wsclient.go`：Git 部分克隆、`sparse-checkout`、写后自动 Snapshot 与离线缓冲客户端（P1）
- `cli/cli.go`：`meshctl` 子命令路由骨架（`user`/`machine`/`task`/`milestone`，P1）

### `deploy/`、`.github/` & `test/` — CI/CD、部署与验收
- `.github/workflows/ci-deploy.yml`：每次 Push 跑 `gofmt`/`vet`/`test -race` 并在 Runner 交叉编译静态二进制；`main` 分支经 GitHub Secrets 免泄露 SSH 自动部署并探活 `/healthz`
- `deploy/migrations/0001_init.sql`：Postgres 16 表结构、部分索引、GIN 全文/三元组索引与按月分区 `audit_events`
- `deploy/postgres-2c2g.conf`：400MiB 内存预算 Postgres 参数配置
- `deploy/docker-compose.yml`、`deploy/docker-compose.runtime.yml`、`deploy/Dockerfile`、`deploy/Dockerfile.runtime`、`deploy/meshd.service`：源码构建与预编译二进制免编译上线配置
- `test/e2e/p0_flow_test.go`：P0 全链路端到端契约闭环测试

### `.agents/` — Agent 工程配置
- `.agents/hooks.json` & `.agents/hooks/state_reminder.mjs`：新会话启动与上下文压缩时强制提醒回读 `.worktree/{design,progress,working}.md` 与 `Architecture.md`
- `.agents/skills/`：仅含 3 个一线编码执行 Skill（`test-driven-development`、`systematic-debugging`、`verification-before-completion`）
