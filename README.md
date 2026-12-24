# Machine Mesh (`ssrconncter`)

[![License: AGPLv3](https://img.shields.io/badge/License-AGPLv3-blue.svg)](LICENSE)

以**机器（Machine）为注册与调度单元**的双层 Agent 协作网络（无云端 LLM）：
- **云端（`cmd/meshd`）**：单 Go 进程（2C2G，`GOMEMLIMIT=300MiB`）+ Postgres 16（`<= 400MiB`）+ 裸 Git（`<= 3` 并发 Pack），提供 WebSocket 控制信令、STUN/P2P 信令与票据、跨机 MCP 路由、`/v1/xfer` 文件暂存续传、零 LLM 记忆与 Hook 工作流、`/metrics` 与 `/dashboard` 观测面板。
- **机器端（`cmd/meshagent`）**：专用低权限 OS 用户运行（无容器沙箱，靠写后自动 Changeset 快照与分级凭证兜底），支持 `watchdog` 自动重启守护、多 CLI/IDE 探测（`agy`/`claude`/`codex`/`opencode`/`gemini`/`script`、`agyide`/`gptide`/`cursor`/`vscode`）、P2P mTLS QUIC 直连隧道（云端兜底）、以及边缘签名 `PeerPolicyManifest` 本地鉴权。
- **入口（Telegram + `meshctl`）**：Telegram 长轮询机器人（身份绑定、快捷路由切换、活跃会话复用、工作流 Hook、5s 节流进度、档 2 确认卡片、文件投递）与运维/IDE CLI。

---

## 核心能力

- **跨机直连与双通道隔离**：控制信令走出站 `wss://.../v1/machine/connect`（启动 RSA-2048 `Katieo` 握手与重启自动轮换），代码树走 `/git/` Smart-HTTP（`--filter=blob:none` 部分克隆 + `sparse-checkout`），大文件走 `/v1/xfer` 分块续传（SHA-256 校验、`Range` 续传、路径沙箱、24h TTL / 4GiB 配额）。
- **P2P 内网穿透隧道**：`cloud/stun` 双端口 RFC 5389 UDP STUN（`3478`/`3479`）+ `machine/tunnel` 同端口复用打洞与 Ed25519 mTLS `quic-go` 直连，空闲超时关闭、离线 `peers.json`/局域网发现保活，失败自动回退云端中继。
- **边缘自治授权与命令防线**：目标机本地持有 Ed25519 密钥签发 `peer_policy.json`（管理员无权中心篡改，防回滚/分叉），支持同归属人默认放行/显式拒绝、全局与单对端命令前缀黑名单（`DeniedCommands`）；默认禁止跨归属人经终端直调 Agent CLI（`agy`/`claude`/`codex`/`opencode`/`gemini`），需显式 `-allow-agent-cli` 放行。
- **交互式终端与进程树回收**：支持 `console_exec` 与持久化 `console_open/write/read/close`、`meshctl console attach`；Windows 绑定 Job Object（`KILL_ON_JOB_CLOSE`）、Unix 绑定进程组，取消时彻底清理子进程树。
- **多 CLI/IDE 适配与开机自启**：`meshagent mcp-stdio -local` 通过回环 `local.endpoint`/`local.secret` 接入 IDE（无长效令牌落盘）；`meshagent service install -trigger logon|boot` 安装自启服务并配合 `watchdog` 守护与限流脱敏重连日志（保护 IDE `mcp-stdio` 子进程）。
- **云端零 LLM 工作流 Hook**：支持声明式多步工作流偏好书编译、`MESH_VERDICT` 解析与事件驱动 Hook 流（跨机器/跨客户端/指定模型与等级编排）。
- **双层记忆与会话历史 Fork**：长期记忆基于 Postgres `tsvector` + `pg_trgm` 按预算编译 `Brief`；短期片段记忆（`mesh_snippet_*`）按用户隔离、LRU 上限（64 条 / 512 KiB）与硬 20 分钟 TTL 上限；会话历史（`session_history_*`）默认无损 `fork` 注入（`agyide` 支持 `brief_mount` 或跨端 `fork`），仅限小组长角色调用。
- **实时可观测性**：云端暴露 `/metrics`（Prometheus）、`/v1/metrics/snapshot` 与零 CDN `/dashboard`；机器端默认在 `127.0.0.1:18761` 提供回环 `/metrics` 与面板。

---

## 目录结构

| 目录 | 说明 |
|---|---|
| `contracts/` | 冻结契约层（仅依赖标准库）：ID、错误码、状态机、权限纯函数、`PeerPolicyManifest`、MCP `ToolSpecs`、隧道/记忆/工作流/指标接口 |
| `contracts/fakes/` | 全接口内存参考实现 |
| `contracts/contracttest/` | 一致性测试套件（`RunDirectory`/`RunTaskService`/`RunWorkspace`/`RunMemory`） |
| `cmd/meshd/` | 云端单二进制组装入口（REST/WS/STUN/VCS/Xfer/观测面板） |
| `cmd/meshagent/` | 机器端守护进程入口（含 `watchdog`/`service`/`peer`/`mcp-stdio`/`mcp-config`） |
| `cmd/meshctl/` | 运维、派单、终端与 IDE MCP CLI 入口 |
| `cloud/identity/` | Postgres 目录：用户角色、令牌与绑定码 SHA-256 哈希、机器公钥钉扎与 `peer_policy_manifests`、启动密钥、IM 路由与会话 |
| `cloud/broker/` | 出站 WebSocket 会话、`Katieo` 握手、跨机 MCP 转发、控制台/文件流中继、P2P 信令与能力票据、PeerPolicy 验签广播与吊销 |
| `cloud/stun/` | 纯标准库双端口 RFC 5389 UDP STUN 服务 |
| `cloud/scheduler/` | Postgres `SKIP LOCKED` 抢单、`(lease_holder, lease_epoch)` 栅栏租约、事件幂等与过期清扫 |
| `cloud/memory/` | Postgres FTS + `pg_trgm` 长期记忆检索与用户隔离 LRU/20m TTL 短期片段存储 |
| `cloud/workflow/` | 零 LLM 工作流偏好书编译、`MESH_VERDICT` 解析与事件驱动 Hook 引擎 |
| `cloud/imgw/` | Telegram 长轮询网关、快捷路由、IM 活跃会话复用、5s 节流编辑与档 2 确认卡片 |
| `cloud/vcs/` | 裸 Git Smart-HTTP（3 并发 Pack 信号量、只追加双重防线、`Promoter`） |
| `cloud/xfer/` | 内容寻址磁盘暂存池（`HEAD/PUT/GET Range` 续传、限速、配额与 GC） |
| `machine/daemon/` | 出站重连续租、本地 MCP Server、边缘 `peer_policy.json` 强校验、P2P 混合直连、写后自动快照与 `pendingInjections` |
| `machine/provider/` | AGY/Claude/Codex/OpenCode/Gemini/Script 适配、MCP 配置翻译、目录探测、会话历史读写与 `fork` 注入、Job Object / 进程组清理 |
| `machine/tunnel/` | 同端口复用 UDP 打洞、mTLS `quic-go` 直连、空闲超时与离线 `peers.json`/局域网发现 |
| `machine/wsclient/` | `--filter=blob:none` 部分克隆、稀疏检出、`SnapshotMeta` Trailer、离线补推与断点续传客户端 |
| `cli/` & `cli/skills/machine-mesh/` | `meshctl` 子命令、`mcp-serve`、IDE 一键配置与内嵌脱敏版使用 Skill |
| `deploy/` & `.github/workflows/` | 2C2G Docker Compose、Postgres 16 迁移（`0001`–`0011`）、观测模板与 GitHub Actions CI/CD |
| `test/unit/` & `test/e2e/` | 模块黑盒单测、契约套件与真栈/二进制/P2P/工作流/PeerPolicy 端到端验收 |
| `docs/` | 架构决策（ADR）、RFC（本机会话/终端/文件流）、安全审计报告与任务书 |

---

## 常用命令速查

### 1. 机器端部署、服务与边缘授权（`meshagent`）

```bash
# 安装开机/登录自启（含 watchdog 守护；无域名自签 CA 请先导入系统信任根，勿关闭 TLS 校验）
meshagent service install -cloud wss://<HOST>:<TLS_PORT>/v1/machine/connect -workdir <WORKDIR> -key <KEY_FILE> -trigger logon
meshagent service status | start | stop | uninstall

# 本机边缘签名授权（仅限目标机本地执行，AI Agent 无写 MCP 工具）
meshagent peer grant -workdir <WORKDIR> -from <CALLER_MACHINE_ID> -tools console_exec,file_transfer [-deny-cmds "rm -rf,sudo"] [-allow-agent-cli] [-expires 24h]
meshagent peer revoke -workdir <WORKDIR> -from <CALLER_MACHINE_ID> [-deny]
meshagent peer deny-cmd -workdir <WORKDIR> [-from <CALLER_MACHINE_ID>] -cmd "rm -rf,sudo"
meshagent peer allow-cmd -workdir <WORKDIR> [-from <CALLER_MACHINE_ID>] -cmd "rm -rf"
meshagent peer set-default -workdir <WORKDIR> -same-owner=true|false
meshagent peer list | peers | verify -workdir <WORKDIR>
```

### 2. 运维、终端、文件与 IDE 接入（`meshctl`）

```bash
# IDE 一键接入（默认 local 模式，走回环 local.endpoint/local.secret）
meshctl ide install --target agyide|gptide|cursor|vscode --workdir <WORKDIR>
meshctl ide status | uninstall --target <TARGET>

# 远程交互终端与文件传输（--server 位于子命令前）
meshctl --server https://<HOST>:<TLS_PORT> console attach --machine <MACHINE_ID>
meshctl --server https://<HOST>:<TLS_PORT> file put|get|ls ...

# 管理与只读审计
meshctl user create|bind-code|boot-key|token ...
meshctl machine register|list|peer-rules|revoke ...   # grant-peer 已禁用，改走机器端 peer grant
meshctl task submit|status|cancel ...
meshctl milestone tag|promote ...
meshctl mcp-serve                                    # 无本地 daemon 时的远程用户模式（MESH_USER_TOKEN）
```

### 3. Telegram Bot 指令

| 指令 | 作用 |
|---|---|
| `/bind <code>` | 绑定 Mesh 用户身份 |
| `/mesh <简称\|auto>` | 切换默认机器（2 字母缩写 + 重名序号）或回到自动调度 |
| `/clt <client>` · `/md <model>` · `/eft <level>` | 切换客户端、模型与推理等级（输错返回可用列表） |
| `/ctx` · `/new` | 查看当前活跃会话上下文 / 开启新会话 |
| `/flowcreate <名称> <安排>` · `/flowlist [名称]` · `/flowdel <名称>` | 创建、查询、删除云端 Hook 工作流 |
| `/flow <名称> <任务>` · `/flow default <名称\|off>` | 运行工作流 / 设为默认流 |
| `/task <内容>` · `/status <id>` · `/cancel <id>` | 派单（绑定后也可直接发文本）、查进度、终止任务 |
| `/key` · `/push <machine> <dst_path>` | 获取当前启动密钥 / 将附件经云端暂存推送至目标机 |

### 4. MCP 工具面（`contracts.ToolSpecs`）

- **终端与子 Agent**：`console_exec`、`console_open`、`console_write`、`console_read`、`console_close`、`agent_spawn`、`agent_list`、`agent_status`、`agent_cancel`
- **工作区与长期记忆**：`workspace_snapshot`、`workspace_restore`、`workspace_diff`、`mesh_milestone_tag`、`mesh_promote`（档 2 确认）、`mesh_memory_write`
- **跨机协同与文件流**：`mesh_machine_list`、`mesh_machine_call`、`mesh_delegate`、`mesh_task_status`、`mesh_file_push`、`mesh_file_pull`
- **工作流 Hook**：`mesh_workflow_save`、`mesh_workflow_list`、`mesh_workflow_get`、`mesh_workflow_delete`、`mesh_workflow_run`、`mesh_workflow_status`
- **小组长专属（短期记忆与历史注入）**：`mesh_snippet_put/list/get/delete`、`session_history_list/read/inject`

---

## 本地构建与验证

```powershell
$env:GOCACHE = "$PWD\.gocache"   # 默认缓存只读时启用
$env:GOFLAGS = "-mod=mod"
gofmt -l .                       # 必须零输出
go vet ./...                     # 退出码 0
go test ./...                    # 单元 + 契约 + E2E
go build -o bin/meshd.exe ./cmd/meshd
go build -o bin/meshagent.exe ./cmd/meshagent
go build -o bin/meshctl.exe ./cmd/meshctl
```

> 云端生产部署见 [deploy/docker-compose.yml](deploy/docker-compose.yml)：`meshd` 仅绑定 `127.0.0.1:8080`（由 Caddy 等反向代理终结 TLS `wss://`/`https://`），并按需放行 UDP `3478`/`3479` 供 STUN 打洞。

---

## 文档导航

- 协作与规范：[AGENTS.md](AGENTS.md) · [Design.md](Design.md) · [Architecture.md](Architecture.md) · [注册机器使用 Skill](cli/skills/machine-mesh/SKILL.md)
- 安全审计：[docs/mvp-security-check.md](docs/mvp-security-check.md)
- ADR：[0001 Broker 拓扑](docs/adr/0001-broker-topology.md) · [0002 Scion 工作区与 Git 后端](docs/adr/0002-workspace-scion-abstraction.md) · [0003 `outcome_unknown` 与栅栏租约](docs/adr/0003-outcome-unknown-and-fencing.md) · [0004 无沙箱分级凭证](docs/adr/0004-no-sandbox-tiered-credentials.md)
- RFC：[0000 模板](docs/rfc/0000-template.md) · [0001 本机交互会话](docs/rfc/0001-local-session.md) · [0002 交互终端通道](docs/rfc/0002-console-channel.md) · [0003 文件流通道](docs/rfc/0003-file-transfer.md)
- 并行任务书：[docs/agents/p1-briefs.md](docs/agents/p1-briefs.md)

## 开源协议

Copyright (C) 2026 Ackenieo.

本项目基于 [GNU Affero General Public License v3.0 (AGPLv3)](LICENSE) 开源。
