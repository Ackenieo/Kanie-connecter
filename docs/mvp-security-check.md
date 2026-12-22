# MVP 安全与系统不变量审计报告

- **审计基线**：`main` (`0c5b919`) · 分支 `agent/security`
- **审计范围**：`contracts/`、`cloud/`、`machine/`、`cli/`、`cmd/`、`deploy/`、`.github/workflows/`
- **验证命令与实测结果**：
  - `gofmt -l .`：零输出（PASS）
  - `go vet ./...`：退出码 0（PASS）
  - `go build ./cmd/...`：三端编译通过（PASS）
  - `go test ./...`：**FAIL** — `cloud/broker` `TestOfferClaimBriefLifecycleAndCancel` (`cloud/broker/broker_test.go:285`: `expected succeeded task, got running`)；其余包全部通过（依赖 Postgres 的用例因未设 `TEST_DATABASE_URL` 而 skip）

---

## 高危与重点风险摘要（Priority Findings）

| 级别 | 模块 | 问题摘要 | 证据位置 |
|---|---|---|---|
| **HIGH** | `cloud/broker` + `cloud/imgw` | **Tier-2 `mesh_promote` Grant 作用域不匹配（功能性阻断）**：`execPromote` 构造 `ConfirmRequest.Summary`（无 `Details` JSON），当 `task.HeadChangeset != args.Changeset` 或 `args.Target != "main"` 时，`parseGrantScope` 签发给 `task.HeadChangeset` / `"main"` 的 Grant，导致后续 `VCS.Promote` 消费 Grant 必然返回 `CodeDenied` | `cloud/broker/mesh_tools.go:300-306,339-353` · `cloud/imgw/confirm.go:240-310` |
| **MEDIUM** | `cloud/imgw` | **IM Chat 绑定仅驻留内存**：`Gateway.userChats` 未持久化到 Postgres `im_bindings`，`meshd` 重启后对已有绑定用户发起 Tier-2 确认会因 `lookupChat` 缺失而默认拒绝 | `cloud/imgw/imgw.go:49` · `cloud/imgw/confirm.go:36-50` · `deploy/migrations/0001_init.sql:14-20` |
| **MEDIUM** | `cloud/broker` | **测试异步竞态导致门禁失败**：`TestOfferClaimBriefLifecycleAndCancel` 发送异步 `MsgTaskResult` 后未等待 `readLoop` 落库即断言终态，稳定复现失败（2/2） | `cloud/broker/broker_test.go:272-286` |
| **MEDIUM** | `machine/daemon` + `contracts` | **`AuditToolCall` 未接入本地 `console_exec` 审计**：`contracts/audit.go:15` 要求记录每次本地工具调用（含 `console_exec` 命令行），当前仅在 `provider` 事件流记录 `EventToolCall`，未写入 `audit_events`；且 `console_exec` 超时/失败分支会跳过当次 `snapshotAndEmit` | `contracts/audit.go:15` · `machine/daemon/tools.go:62-90` |

---

## 1. 2C2G 与资源护栏（Invariant 1）— **PASS**

| 检查项 | 状态 | 证据 (`file:line`) |
|---|---|---|
| `cloud/*` 零 LLM / Embedding / 向量库依赖 | **PASS** | `go.mod:5-17` 仅含 `pgx/v5`、`coder/websocket`、`golang.org/x/sys`；`cloud/` 全量检索零模型 SDK/向量依赖，`cloud/memory/postgres.go:191-194` 仅用 `tsvector` + `pg_trgm` |
| `pgxpool` `MaxConns <= 25` | **PASS** | `cmd/meshd/app.go:73` 设 `pcfg.MaxConns = 20`；`deploy/postgres-2c2g.conf:5` 与 `deploy/docker-compose.yml:20` 设 `max_connections = 30` |
| `cloud/vcs` 并发 Pack 信号量 `<= 3` 与内存配置 | **PASS** | `cloud/vcs/vcs.go:29,62-64,74,102-108` 默认并执行 `DefaultMaxConcurrentPacks = 3`；`cloud/vcs/backend.go:81-82` 设 `pack.windowMemory=64m`、`pack.threads=1`（`deploy/Dockerfile:10-13`、`deploy/Dockerfile.runtime:4-7` 同配；注：`vcs.NewServer` 未对调用方传入 `>3` 做硬上限钳位，`cmd/meshd/main.go:23` 默认 3） |
| `contracts.Max*Bytes` 截断/校验 | **PASS** | `Prompt` (`64KiB`): `cloud/scheduler/postgres.go:50-52`；`EventText` (`16KiB`): `cloud/scheduler/events.go:15`；`Summary` (`8KiB`): `cloud/scheduler/leases.go:159`、`machine/daemon/runner.go:150-152,215-217`；`ToolOutput` (`64KiB`): `cloud/broker/mesh_tools.go:423`、`machine/daemon/tools.go:348-367`、`machine/provider/provider.go:71-72`、`machine/wsclient/git.go:202-205`；`MemoryEntry` (`4KiB`): `cloud/memory/postgres.go:114`；`AuditDetail` (`4KiB`): `cmd/meshd/audit_pg.go:32` |
| 有界队列、锁内零 I/O、协程绑定 `ctx`+`WaitGroup` | **PASS** | 队列：`cloud/broker/broker.go:22` (`64`)、`machine/daemon/conn.go:32` (`256`)、`machine/provider/provider.go:182` (`64`)、`script.go:55` (`32`)；全部 `sync.Mutex`/`RWMutex` 仅保护内存状态（`wsclient` 使用 channel `opGate` 序列化磁盘/Git 操作）；后台协程均绑定 `ctx` 并在 `Router.Close` (`broker.go:180-194`)、`meshApp.close` (`app.go:202-211`)、`Daemon.Run` (`conn.go:93-128`) 中 `Wait()` 回收 |

---

## 2. 投递语义与栅栏租约（Invariant 2）— **PASS（含 1 项测试 FAIL）**

| 检查项 | 状态 | 证据 (`file:line`) |
|---|---|---|
| 投递后断线/超时返回不可重试 `CodeOutcomeUnknown` | **PASS** | `contracts/errors.go:30,35-37` (`Retryable()==false`)；`cloud/broker/rpc.go:115-137,182-212,230-251` 投递前返 `CodeMachineOffline`/`CodeUnavailable`，写出 WS 后断线或超时必返 `CodeOutcomeUnknown`；`machine/daemon/tools.go:238-249,288-299` 同语义 |
| 机器端写操作校验 `(lease_holder, lease_epoch)` | **PASS** | `cloud/scheduler/leases.go:84-104` (`Start`)、`106-143` (`Renew` + `Abandon`)、`145-193` (`Transition`)、`cloud/scheduler/events.go:40-54` (`RecordEvent`)、`cloud/broker/rpc.go:39-41` (`CallWithHop`)、`cloud/broker/mesh_tools.go:70-73` (`handleMeshRequest`) 均校验并在失配时返 `CodeLeaseLost` |
| `OnLeaseExpiry` 状态转移铁律 | **PASS** | `contracts/task.go:28-34,51-59` 与 `cloud/scheduler/leases.go:195-279` (`FOR UPDATE SKIP LOCKED`)：`leased -> queued`；`running\|delegated\|awaiting_confirm -> outcome_unknown`（终态永不重排） |
| 禁止对契约错误文本做 `strings.Contains` 分支 | **PASS** | 契约错误统一使用 `c.IsCode` / `c.CodeOf`；`cloud/imgw/telegram.go:238` 与 `machine/wsclient/offline.go:152-158` 仅对外部 Telegram API / `git push` stderr 文本做归类映射 |
| 并发与契约测试套件状态 | **FAIL** | `cloud/broker/broker_test.go:272-286` (`TestOfferClaimBriefLifecycleAndCancel`) 存在异步读取竞态导致 `go test ./...` 失败 |

---

## 3. 50 人双重授权与凭据安全（Invariant 3）— **WARN（含 HIGH 阻断）**

| 检查项 | 状态 | 证据 (`file:line`) |
|---|---|---|
| `contracts/policy.go` 纯函数全链路执行 | **PASS** | `CanDispatch`: `cloud/scheduler/offers.go:82`、`cloud/broker/broker.go:156`、`mesh_tools.go:143`；`CheckSubmit`/`CheckDelegate`: `cloud/scheduler/postgres.go:93,108`；`AuthorizeCall`: `cloud/broker/rpc.go:60`；`CanConfirm`: `cloud/imgw/confirm.go:133`；`CanCancel`: `cloud/scheduler/postgres.go:195` |
| `Hop > 0` 传递调用拦截并记 `AuditAuthDenied` | **PASS** | `contracts/policy.go:104-106`；`cloud/broker/rpc.go:60-82,102` 设置 `Hop: hop+1` 并在拒绝时写入 `AuditAuthDenied`；`machine/daemon/tools.go:14` 禁止远程 `CallInvoke` 触发 `mesh_*`，`subagent.go:40-44` 不注入 `MESH_MCP_URL` |
| 绑定码、机器令牌、Grant 仅存 SHA-256 哈希 | **PASS** | Postgres 生产路径：`cloud/identity/postgres.go:41-44,219,260,290,344` 与 `cmd/meshd/grants_pg.go:28-31,50,71` 全量存储 SHA-256（注：`contracts/fakes/directory.go:17,19` 仅在 `-inmemory` 开发/测试态存明文映射） |
| 零明文令牌日志泄露 | **PASS** | 全仓 `slog`/`log` 检索无明文 Token、Grant、BindCode 或 Bot Token；`cloud/imgw/telegram.go:311-317` 对 `client.Do` 报错脱敏（不回传含 Bot Token 的 URL） |
| Admin Token 恒定时间比对且非内存模式 Fail-Closed | **PASS** | `cmd/meshd/http_api.go:57-66` 使用 `subtle.ConstantTimeCompare`；`cmd/meshd/app.go:159` 设 `devNoAuth: cfg.InMemory && cfg.AdminToken == ""`，非内存模式空令牌直接拒绝（401） |
| Tier-2 `mesh_promote` Grant 作用域对齐 | **HIGH** | 见顶部摘要：`execPromote` 与 `parseGrantScope` 对非 `HeadChangeset` 或非 `main` 目标分支会生成错误作用域 Grant，导致合法批准后仍被拒绝；另 `Gateway.userChats` 重启后丢失 |

---

## 4. 无沙箱可恢复性与进程树清理（Invariant 4）— **WARN**

| 检查项 | 状态 | 证据 (`file:line`) |
|---|---|---|
| Tier-1 本地写后自动快照并发送 `EventSnapshot` | **PASS** | `machine/daemon/runner.go:138,173-177,243-268`、`tools.go:81-83,100-102,141-143,169`、`subagent.go:81-101` 均自动触发 `Workspace.Snapshot` 并在 `Created==true` 时发 `EventSnapshot`（注：远程 `console_exec` 无 task 上下文 `at==nil`，本地 `console_exec` 返回错误时跳过当次快照、延迟至任务退出 `ws.Close` 时补拍） |
| `cloud/vcs` 拒绝强推、删 ref、覆盖里程碑与直推 `main` | **PASS** | 双重防线：`cloud/vcs/guard.go:28-68`（pkt-line 预检）+ `cloud/vcs/backend.go:19-46,83-84,94-100`（`pre-receive` hook + `denyNonFastForwards`/`denyDeletes`）；`refs/heads/main` 仅允许持有效一次性 Grant 经 `cloud/vcs/promote.go:18-53` 推进 |
| Windows `machine/provider` Job Object 进程树回收 | **PASS** | `machine/provider/job_windows.go:53-123` 对 `Session.Cancel` (`provider.go:171,216`) 与 `console_exec` (`provider.go:79,96`) 均启用 `JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE` 并轮询 `ActiveProcesses == 0` 确认子进程树退出 |
| `AuditToolCall` 本地执行审计缺口 | **WARN** | `contracts/audit.go:15` 定义的 `AuditToolCall` 尚未从 `machine/daemon` (`console_exec`) 上报写入云端 `audit_events` |

---

## 5. 编码规范、依赖许可证与 Git 卫生（Invariant 5）— **PASS**

| 检查项 | 状态 | 证据 (`file:line`) |
|---|---|---|
| `go.mod` 直接依赖白名单 | **PASS** | `go.mod:5-9` 仅包含 `github.com/coder/websocket v1.8.15`、`github.com/jackc/pgx/v5 v5.13.0`、`golang.org/x/sys v0.50.0` |
| 洁净室实现与许可证合规 | **PASS** | `LICENSE` 已迁移为 GNU AGPLv3；现有依赖（`coder/websocket` ISC、`pgx/v5` MIT、`golang.org/x/sys` BSD-3、`quic-go` MIT）均兼容 AGPLv3 |
| 单向依赖与无全局可变状态 | **PASS** | `cloud/*` 仅依赖 `contracts`（零跨包耦合、零 `machine/*` 引用）；`machine/*` 零生产 `cloud/*` 引用；生产代码零包级可变状态（仅 `cloud/broker/mesh_tools.go:14`、`vcs/promote.go:14`、`wsclient/git.go:13` 含只读正则，`daemon/conn.go:20` 含哨兵错误） |
| Git 提交身份与 CI/CD 密钥卫生 | **PASS** | `git log` 中 P1 提交均由 `Ackenieo <m13435714563@163.com>` 署名且无 AI 代名；`.github/workflows/ci-deploy.yml:138-177,206-209` 通过 stdin 写 `chmod 600 .env` 并在 `always()` 清理临时 SSH 密钥 |
| 文件行数与细节加固（非阻断） | **WARN** | `cloud/broker/session.go` (507 行)、`cloud/broker/mesh_tools.go` (427 行)、`cloud/identity/postgres.go` (414 行) 略超 400 行建议目标（均低于 600 行硬上限）；`cmd/meshd/app.go:68` 在 `DSN==""` 且 `-inmemory=false` 时会静默回退内存存储（Admin 鉴权仍 fail-closed）；`machine/wsclient/repo.go:207` 通过 `git -c http.extraHeader` 传入 Bearer Token（建议改用环境配置参数） |
