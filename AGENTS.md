# AGENTS.md — Machine Mesh (`ssrconncter`) 协作与开发铁律

- **云端 (`cmd/meshd`)**：单 Go 进程 + 调优 Postgres 16 + 裸 Git，运行于 **2C2G** 服务器（云端零 LLM / Embedding）。
- **机器端 (`cmd/meshagent`)**：专用低权限系统用户运行（无容器沙箱），暴露本地 MCP 工具（`contracts.ToolSpecs`）给出站连接云端的权威 CLI（`claude`/`codex`）。
- **入口 (`cloud/imgw` + `cmd/meshctl`)**：Telegram 长轮询（`/bind`、`/task`、5s 节流编辑、档 2 确认卡片）与运维 CLI。

---

## 0. Git 提交与文档极简铁律

- **提交身份**：固定使用 `cthus <2452382928@qq.com>`（仓库级 `user.name`/`user.email` 已锁定），严禁 `Ackenieo`、AI 代名或 `Co-authored-by` 署名。
- **一事一中文提交**：每完成一件独立事项，通过第 5 节门禁后立即原子提交，格式 `<类型>(<模块>): <中文简述>`（`feat|fix|refactor|test|docs|chore|perf`）。
- **极简省 Token 铁律**：所有文档只写路径、符号、结论与单行列表，禁写背景散文与客套铺垫；严禁写文档消耗的 Token 超过编码本身。

---

## 1. Worktree 状态三件套与 `Architecture.md` 归档

每次新建或进入 Worktree 开发时，在本地 `.worktree/`（已 gitignore，防污染提交且避开 Windows 根 `Design.md` 大小写冲突）维护 3 个极简文件：
1. `.worktree/design.md`：本次需求的全局目标与边界（少改，`<= 30` 行）。
2. `.worktree/working.md`：手头跨轮推进的在办事项、卡点与中间态（弥补单轮 todo 局限，`<= 30` 行）。
3. `.worktree/progress.md`：所有已落地的确定性改动流水（`文件路径: 改动点` 一行一条）。

- **压缩与恢复必读**：上下文压缩或新会话启动时（`.agents/hooks.json` 自动触发提醒），先回读 `.worktree/{design,progress,working}.md` 与 [Architecture.md](./Architecture.md) 校准状态再动手。
- **删树前归档与终验**：Worktree 任务生命末尾合并删除前，先将 `.worktree/progress.md` 的文件功能变更同步到根 [Architecture.md](./Architecture.md) 并推送；**仅在此时**必须等待该提交的 GitHub Actions CI/CD 全绿后，才算任务完成、才允许删除 Worktree。

---

## 2. 整体架构与编码风格标准（最高优先级）

@[Design.md](./Design.md)

---

## 3. 目录所有权与契约边界

每个 Agent 在独立分支/Worktree（`agent/<role>`）内**只允许修改自有目录**：

| Role | 自有目录 | 禁改范围 |
|---|---|---|
| `coordinator` | `contracts/`, `cmd/meshd/`, `docs/`, `AGENTS.md`, `Design.md`, `Architecture.md` | — |
| `broker` | `cloud/identity/`, `cloud/broker/` | `contracts/`, 其他 `cloud/*`, `machine/*` |
| `scheduler` | `cloud/scheduler/` | `contracts/`, 其他 `cloud/*`, `machine/*` |
| `daemon` | `machine/daemon/`, `machine/provider/`, `cli/`, `cmd/meshagent/`, `cmd/meshctl/` | `contracts/`, `cloud/*`, `machine/wsclient/` |
| `workspace` | `cloud/vcs/`, `machine/wsclient/` | `contracts/`, 其他 `cloud/*`, `machine/daemon/` |
| `memory` | `cloud/memory/` | `contracts/`, 其他 `cloud/*`, `machine/*` |
| `im` | `cloud/imgw/` | `contracts/`, 其他 `cloud/*`, `machine/*` |
| `qa` | `test/e2e/`, `deploy/` | 全部生产代码包 |
| `security` | 全仓只读；按指派在 `docs/` 出具报告 | 全部代码目录 |

- **契约先行**：未完成的兄弟模块一律通过 `contracts` 接口 + `contracts/fakes` 对接；需改 `contracts/` 时先按 [docs/rfc/0000-template.md](./docs/rfc/0000-template.md) 提 RFC。

---

## 4. 四大系统硬性不变量

1. **2C2G 资源红线**：`cloud/*` 零 LLM；`/git/` 走 `<= 3` 并发 Pack 信号量（`pack.windowMemory=64m, threads=1`）；Postgres 连接池 `<= 25`；入库/转发前强制执行 `contracts.Max*Bytes` 截断。
2. **投递语义与栅栏租约**：仅未投递请求可返回可重试的 `machine_offline`/`unavailable`；已写出但超时/断线一律返回禁自动重放的 `CodeOutcomeUnknown`。每次机器端写操作校验租约 `(Holder, Epoch)`（过期返 `CodeLeaseLost`），租约超时严格执行 `contracts.OnLeaseExpiry`（`leased -> queued`，运行态一律进终态 `outcome_unknown`）。
3. **50 人双重授权与凭据脱敏**：直接调用 [contracts/policy.go](./contracts/policy.go) 纯函数；透传 `CreatedBy`（`OnBehalfOf`），拦截 `Hop > 0` 传递调用并记 `AuditAuthDenied`；数据库只存令牌、绑定码与一次性 `Grant` 的 SHA-256 哈希。
4. **无沙箱可恢复与进程树回收**：每次 `Tier1WorkspaceWrite` 工具执行后自动触发 `Workspace.Snapshot` 并发 `EventSnapshot`；`cloud/vcs` Hook 拒绝强推、删 ref、覆盖里程碑标签及无 Grant 推进 `main`；Windows 下 `machine/provider` 必须绑定 **Job Object**（`KILL_ON_JOB_CLOSE`）确保 `Cancel` 彻底杀净子进程树。

---

## 5. 构建、测试与契约验收门禁

```powershell
$env:GOCACHE = "$PWD\.gocache"   # 默认缓存只读时启用
$env:GOFLAGS = "-mod=mod"
gofmt -l .                       # 必须零输出
go vet ./...                     # 必须退出码 0
go test ./...                    # 单元 + 契约 + E2E 全绿
go build ./cmd/...               # 三端二进制编译通过
```

真实实现合并前必须在 `_test.go` 跑通 [contracts/contracttest/suites.go](./contracts/contracttest/suites.go)：
`cloud/identity` → `RunDirectory` | `cloud/scheduler` → `RunTaskService` | `cloud/vcs`+`machine/wsclient` → `RunWorkspace` | `cloud/memory` → `RunMemory`。

---

## 6. 按需索引（文档与一线干活 Skill）

- **全仓目录与文件功能速查**：[Architecture.md](./Architecture.md)
- **Postgres 表结构与 2C2G 参数**：[deploy/migrations/0001_init.sql](./deploy/migrations/0001_init.sql) · [deploy/postgres-2c2g.conf](./deploy/postgres-2c2g.conf)
- **P1 角色任务书与 ADR**：[docs/agents/p1-briefs.md](./docs/agents/p1-briefs.md) · [docs/adr/](./docs/adr/)
- **干活 Skill（`.agents/skills/`）**：
  - 写功能/实现契约：`.agents/skills/test-driven-development/SKILL.md`
  - 查测试失败/竞态/异常：`.agents/skills/systematic-debugging/SKILL.md`
  - 提交与报完工前实跑验真：`.agents/skills/verification-before-completion/SKILL.md`
