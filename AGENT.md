# AGENT.md — Machine Mesh (`ssrconncter`) Engineering & Collaboration Manual

Machine Mesh (`module github.com/machine-mesh/mesh`) is a machine-unit, two-tier agent network for a 50-person team:
- **Cloud (`cmd/meshd`)**: Single Go binary + tuned PostgreSQL 16 + bare Git repositories running on a **2 vCPU / 2 GiB RAM** Linux server (**zero cloud-side LLM or embeddings**).
- **Machine (`cmd/meshagent`)**: Runs under a dedicated unprivileged OS user on member machines (no container sandbox). Exposes local console/CLI/workspace MCP tools (`contracts.ToolSpecs`) to the vendor authority CLI (`claude` / `codex`) and connects outbound-only to `meshd` over WebSocket (`/v1/machine/connect`) and Git smart-HTTP (`/git/`).
- **Entry (`cloud/imgw` + `cmd/meshctl`)**: Telegram Bot long-polling (`/bind`, `/task`, `/status`, `/cancel`, debounced 5s progress edits, and Tier-2 confirmation cards) plus admin/operator CLI.

---

## 0. Git 提交铁律（每做一件事必须以项目所有者身份中文提交）

- **提交身份（强制）**：所有提交必须使用项目所有者本人的 Git 身份，严禁使用 AI 代名，也严禁在提交信息中添加 `Co-authored-by` 等任何 AI 署名：
  - `user.name`: `Ackenieo`
  - `user.email`: `m13435714563@163.com`
  - 在新建 Git Worktree 或首次提交前，先核对 `git config user.name` 与 `git config user.email`。
- **提交时机（一事一提交）**：**每完成一件独立事项**（一个子功能、一次 Bug 修复、一份契约/文档变更、一组测试补齐），在跑通第 4 节验证门禁后**立即执行一次原子 Git Commit**，禁止把多件事攒成巨型提交，也禁止结束任务时遗留未提交改动。
- **提交语言与格式（全中文）**：标题与正文必须使用**中文**，采用约定式前缀：
  - 格式：`<类型>(<模块>): <中文简明描述>`（类型取 `feat` / `fix` / `refactor` / `test` / `docs` / `chore` / `perf`）
  - 示例：`feat(scheduler): 实现基于 SKIP LOCKED 的任务抢单与 Epoch 栅栏校验`

---

## 1. 整体架构与编码风格标准（直接引用 `Design.md`，最高优先级）

开始任何设计、编码或代码审查前，必须严格遵循 `Design.md` 中定义的分层单向依赖、2C2G 计算下沉原则以及 Go / PostgreSQL / 并发 / 错误处理编码规范：

@[Design.md](./Design.md)

---

## 2. Directory Ownership & Parallel Worktree Rules

Each agent works in its own branch/worktree (`agent/<role>`) and **writes only to its owned paths**:

| Role | Owned Paths | Forbidden Without Coordinator Approval |
|---|---|---|
| `coordinator` | `contracts/`, `cmd/meshd/`, `docs/`, `AGENT.md`, `AGENTS.md`, `Design.md` | — |
| `broker` | `cloud/identity/`, `cloud/broker/` | `contracts/`, other `cloud/*`, `machine/*` |
| `scheduler` | `cloud/scheduler/` | `contracts/`, other `cloud/*`, `machine/*` |
| `daemon` | `machine/daemon/`, `machine/provider/`, `cli/`, `cmd/meshagent/`, `cmd/meshctl/` | `contracts/`, `cloud/*`, `machine/wsclient/` |
| `workspace` | `cloud/vcs/`, `machine/wsclient/` | `contracts/`, other `cloud/*`, `machine/daemon/` |
| `memory` | `cloud/memory/` | `contracts/`, other `cloud/*`, `machine/*` |
| `im` | `cloud/imgw/` | `contracts/`, other `cloud/*`, `machine/*` |
| `qa` | `test/e2e/`, `deploy/` | Production packages (`contracts/`, `cloud/`, `machine/`, `cli/`) |
| `security` | Read-only across repo; writes review reports in `docs/` when assigned | All code paths |

- **Contract-First Seam**: `contracts/` is the frozen wire format and module interface boundary. Depend on unbuilt sibling modules via `contracts` interfaces + `contracts/fakes`—never import another module's concrete internals across cloud/machine boundaries.
- **Changing Contracts**: Do not edit `contracts/` ad hoc. Draft `docs/rfc/NNNN-<slug>.md` from [docs/rfc/0000-template.md](./docs/rfc/0000-template.md) stating motivation, wire/state impact, and affected roles.

---

## 3. Non-Negotiable Invariants

1. **2C2G Cloud Resource Ceiling**
   - Never introduce LLM calls, embedding models, or unbounded in-memory buffers inside `cloud/*`.
   - Gate every `git-upload-pack` / `git-receive-pack` invocation through the `cloud/vcs` concurrency semaphore (`<= 3` concurrent packs) and keep `pack.windowMemory=64m`, `pack.threads=1`.
   - Enforce `contracts.MaxSummaryBytes`, `MaxEventTextBytes`, `MaxPromptBytes`, `MaxToolOutput`, `MaxMemoryEntryBytes`, and `MaxAuditDetail` before persisting or forwarding.
   - Keep cloud Postgres pool `<= 25` connections (`postgres-2c2g.conf` sets `max_connections = 30`).

2. **Delivery vs. `outcome_unknown` & Fencing Leases**
   - Return retryable `CodeMachineOffline` or `CodeUnavailable` **only** when a request was provably not delivered to the target machine.
   - Once a frame is written to the target session and timeout/disconnect happens before a reply arrives, return **`CodeOutcomeUnknown`** (`Retryable() == false`). Never auto-retry `outcome_unknown`.
   - Enforce lease `(Holder, Epoch)` fencing on every machine-originated mutation (`Start`, `Renew`, `Transition`, `RecordEvent`, `Call`); reject stale epochs with `CodeLeaseLost`.
   - Expire leases strictly via `contracts.OnLeaseExpiry`: `leased -> queued` (safe, execution not started), while `running | delegated | awaiting_confirm -> outcome_unknown` (terminal, never re-queued).

3. **50-User Authorization, Hop Limit & Credential Hygiene**
   - Call the normative functions in [contracts/policy.go](./contracts/policy.go) (`CanDispatch`, `CheckSubmit`, `CheckDelegate`, `AuthorizeCall`, `CanConfirm`, `CanCancel`) directly; never duplicate policy checks.
   - Propagate the human task creator (`CreatedBy` / `OnBehalfOf`) across delegation (`MaxDelegationDepth == 1`), `mesh_machine_call` (`Hop == 0` only; reject `Hop > 0` before lease checks and log `AuditAuthDenied`), `SnapshotMeta.User`, and `AuditEvent`.
   - Store only SHA-256 hashes of machine bearer tokens, `/bind` codes, and single-use Tier-2 `Promote` grants in Postgres; never log raw tokens or `TELEGRAM_BOT_TOKEN`.

4. **No-Sandbox Recoverability & Subprocess Cleanup**
   - Every write-capable local tool execution (`Tier1WorkspaceWrite`) must trigger an automatic `Workspace.Snapshot` recording `SnapshotMeta{Task, Machine, User, ToolCall}` and emit `EventSnapshot`.
   - `cloud/vcs` hooks must reject non-fast-forward updates, ref deletions, overwrites of `refs/tags/milestones/*`, and ungranted updates to `refs/heads/main`.
   - On Windows, `machine/provider` must attach spawned vendor CLI processes (`claude`, `codex`) to a **Windows Job Object** with `JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE` so `Session.Cancel` deterministically reaps the entire child tree before returning.

---

## 4. Build, Test & Conformance Gates

Run before every commit or handoff (verify exit code `0`, never assume):

```powershell
# Note on Windows hosts where default GOCACHE is read-only:
$env:GOCACHE = "$PWD\.gocache"
$env:GOFLAGS = "-mod=mod"

gofmt -l .          # must print nothing
go vet ./...        # must exit 0
go test ./...       # all unit, conformance, and e2e tests must pass
go build ./cmd/...  # meshd, meshagent, meshctl must compile cleanly
```

### Mandatory Conformance Suites ([contracts/contracttest/suites.go](./contracts/contracttest/suites.go))
A real backend implementation is **not mergeable** until its test file runs and passes its contract suite:
- `cloud/identity` → `contracttest.RunDirectory(t, store)`
- `cloud/scheduler` → `contracttest.RunTaskService(t, newEnv)`
- `cloud/vcs` + `machine/wsclient` → `contracttest.RunWorkspace(t, newWS)`
- `cloud/memory` → `contracttest.RunMemory(t, store)`

---

## 5. Context Pointers (Docs & Workspace Skills)

Load these only when your task hits the corresponding branch:

### Project Documents
- **2C2G memory budget, dual-channel topology & multi-user security**: [docs/architecture.md](./docs/architecture.md)
- **Postgres 16 schema, indexes, FTS/trigram & partitioned audit table**: [deploy/migrations/0001_init.sql](./deploy/migrations/0001_init.sql) & [deploy/postgres-2c2g.conf](./deploy/postgres-2c2g.conf)
- **Phase 1 per-role deliverables & acceptance gates**: [docs/agents/p1-briefs.md](./docs/agents/p1-briefs.md)
- **Architecture Decision Records (`0001`–`0004`)**: [docs/adr/](./docs/adr/)

### Workspace Skills (`.agents/skills/`)
- **Goroutines, WebSocket session loops, bounded semaphores, context cancellation**: `.agents/skills/go-concurrency-patterns/SKILL.md`
- **Postgres `SKIP LOCKED` queues, GIN `tsvector`/`pg_trgm`, range partitioning**: `.agents/skills/postgresql-table-design/SKILL.md`
- **Token hashing, single-use bind/grant codes, multi-user ACLs**: `.agents/skills/auth-implementation-patterns/SKILL.md`
- **Implementing any module or bugfix (Red-Green-Refactor against `contracttest`)**: `.agents/skills/test-driven-development/SKILL.md`
- **Parallel multi-agent branch isolation (`agent/<role>`)**: `.agents/skills/using-git-worktrees/SKILL.md`
- **Designing module interfaces or reviewing boundary leakage**: `.agents/skills/codebase-design/SKILL.md`
- **Breaking a phase/RFC into atomic implementation steps**: `.agents/skills/writing-plans/SKILL.md`
- **Recording or superseding an ADR / RFC**: `.agents/skills/architecture-decision-records/SKILL.md`
- **Pre-handoff / pre-merge check**: `.agents/skills/verification-before-completion/SKILL.md`
