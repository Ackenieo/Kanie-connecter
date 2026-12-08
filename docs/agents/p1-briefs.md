# P1 多 Agent 并行开发任务书（`/teamwork` 专用）

> **全局铁律（所有 Worker 必读）**
> 1. 你的工作区应使用独立 Git Worktree（`/teamwork` 中 `workspace: "share"`），分支命名为 `agent/<role>`；开工前必读 `AGENTS.md`、`Design.md`、`Architecture.md`，并在 `.worktree/` 初始化极简 `design.md`、`working.md`、`progress.md`（结项前将结构变更同步回 `Architecture.md`）。
> 2. **严禁修改 `contracts/` 或他人负责的目录**。若发现契约缺陷，在 `docs/rfc/` 提交提案并通知协调者。
> 3. 其他尚未完成的模块一律通过 `github.com/Ackenieo/ssrconnecter/contracts/fakes` 对接，严格遵守 `Design.md` 单向依赖与编码风格。
> 4. 交付前必须通过 `go vet ./...`、`go test ./...` 以及对应模块的 `contracts/contracttest` 一致性测试套件。
> 5. **每完成一件事必须立即用中文提交**，且 Git 身份固定为 `cthus <2452382928@qq.com>`（严禁 `Ackenieo` 与 AI 署名）。

---

## 1. `broker` Worker（Broker Agent）
- **独占目录**：`cloud/identity/`, `cloud/broker/`
- **P1 目标**：
  1. 在 `cloud/identity` 实现基于 Postgres（对齐 `deploy/migrations/0001_init.sql`）的 `contracts.Directory` + `contracts.DirectoryAdmin`，令牌与一次性绑定码仅存 SHA-256 哈希。
  2. 在 `cloud/broker` 实现 `/v1/machine/connect` WebSocket 握手鉴权、`Hello`/`Welcome`、心跳续期、任务 `TaskOffer` 推送、断线清理及 `RevokeMachine` 实时下发 `MsgKill`。
- **完成标准**：通过 `contracttest.RunDirectory`；100 个模拟 WebSocket 会话常驻内存增量 `< 50 MiB`。

## 2. `scheduler` Worker（Scheduler Agent）
- **独占目录**：`cloud/scheduler/`
- **P1 目标**：基于 Postgres `SELECT ... FOR UPDATE SKIP LOCKED` 实现 `contracts.TaskService`（提交配额校验、`Offers`、`Claim` 原子抢单、`Epoch` 栅栏校验、`RecordEvent` 幂等去重、`ExpireLeases`）。
- **完成标准**：通过 `contracttest.RunTaskService`（含并发抢单竞态与 `running -> outcome_unknown` 永不重排验证）。

## 3. `daemon` Worker（Daemon Agent）
- **独占目录**：`machine/daemon/`, `machine/provider/`, `cli/`, `cmd/meshagent/`, `cmd/meshctl/`
- **P1 目标**：
  1. `machine/daemon`：出站 WebSocket 自动重连、心跳续租、抢单后打开独立工作区、本地 MCP Server（暴露 `contracts.ToolSpecs`，每次写工具调用后自动触发 `Workspace.Snapshot` 并上报 `EventSnapshot`）。
  2. `machine/provider`：Claude Code CLI 适配层，在 Windows 上使用 **Job Object** 确保 `Cancel` 时子进程树 100% 退出。
  3. `cli`：实现 `meshctl user`、`meshctl machine`、`meshctl task submit|status|cancel`。
- **完成标准**：单元测试覆盖重连租约丢失（收到 `Abandon` 立即杀子进程）与 Windows 子进程树清理确认。

## 4. `workspace` Worker（Workspace Agent）
- **独占目录**：`cloud/vcs/`, `machine/wsclient/`
- **P1 目标**：
  1. `cloud/vcs`：裸 Git 仓库初始化、Smart-HTTP 处理、3 并发信号量限流、服务端 `pre-receive` Hook（拒绝强推、拒绝删 ref、拒绝覆盖 `refs/tags/milestones/*`、保护 `refs/heads/main` 仅允许 `Promoter.Promote` 凭一次性 Grant 推进）。
  2. `machine/wsclient`：基于本地 Git CLI 实现 `contracts.Workspace`（`--filter=blob:none` 部分克隆、`sparse-checkout`、带 `SnapshotMeta` Trailer 的自动提交、断网本地队列缓冲）。
- **完成标准**：`cloud/vcs` + `machine/wsclient` 联调通过 `contracttest.RunWorkspace`；强推与删 ref 测试被拒绝。

## 5. `memory` Worker（Memory Agent）
- **独占目录**：`cloud/memory/`
- **P1 目标**：基于 Postgres `tsvector` + `pg_trgm` 实现 `contracts.Memory`（零 LLM），严格执行 `ScopeUser`/`ScopeMachine`/`ScopeProject` 隔离与 `BudgetBytes` 上限截断。
- **完成标准**：通过 `contracttest.RunMemory`。

## 6. `qa` Worker（QA Agent，P1 验收与部署验证）
- **独占目录**：`test/e2e/`, `deploy/`
- **P1 目标**：搭建 E2E-1 自动化集成测试（`meshctl` 提交 -> `meshd` -> `meshagent` 假 Provider 改文件 -> 生成多个 Changeset -> `Restore` 任意历史版本验证），并校验 `deploy/docker-compose.yml` 构建通过。
