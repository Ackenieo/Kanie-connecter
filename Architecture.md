# Architecture.md — 项目目录与文件功能索引

> 维护规则：仅用“一行一文件/目录”记录职责与关键入口；每个 Worktree 结束删除前，将 `.worktree/progress.md` 中的确定性结构变更合入本文件。

## 1. 运行形态与 2C2G 预算基线
- **拓扑**：`cmd/meshd`（2C2G 单进程，无 LLM，`GOMEMLIMIT=300MiB`）+ Postgres 16（`<= 400MiB`，`MaxConns=20`）+ 裸 Git（`<= 3` 并发 Pack，`<= 600MiB`） ↔ 机器端 `cmd/meshagent`（专用系统账户、无沙箱、出站 WebSocket + `/git/`）。

## 2. 目录与文件索引

### `contracts/` — 冻结契约层（协调者独占，仅依赖标准库）
- `contracts/ids.go`：实体前缀 ULID 生成与校验（`UserID`/`MachineID`/`TaskID`/`ProjectID`/`TransferID` 等）及内容寻址 `ChangesetID`
- `contracts/errors.go`：线协议错误码 `*Error`；区分可重试（`machine_offline`/`unavailable`）与禁自动重放（`outcome_unknown`）
- `contracts/task.go`：任务状态转移表 `TaskTransitions`、租约栅栏 `Lease{Holder,Epoch}`、`OnLeaseExpiry`、输出字节上限常量
- `contracts/policy.go`：50 人权限纯函数（`CanDispatch`/`CheckSubmit`/`CheckDelegate`/`AuthorizeCall`/`AuthorizeTransfer`/`AuthorizeTransferWithPolicy`/`CanConfirm`/`CanCancel`）
- `contracts/peer_policy.go`：边缘自治 Ed25519 签名 `PeerPolicyManifest` 规范化、签验、防回滚/分叉与 `EvaluatePeerPolicy` 判定纯函数
- `contracts/control.go`：`/v1/machine/connect` WebSocket `Envelope` 帧与控制消息定义（含 `boot.key`/`auth.challenge`/`auth.response`、`XferOffer`/`XferDone` 与 `CallOrigin`）
- `contracts/bootkey.go`：服务端每次启动生成的 RSA-2048 密钥对、`Katieo` 挑战加解密、密钥校验与分发契约接口
- `contracts/mcp.go`：暴露给权威 Agent 的本地、控制台与跨机文件流 MCP 工具参数结构体及 JSON Schema（`ToolSpecs`）
- `contracts/xfer.go`：云端内容寻址暂存与 HTTP 分块续传契约（`TransferRecord`、`TransferService`、32KiB/8MiBps/24h/4GiB 限额常量）
- `contracts/workspace.go`：与底层 VCS 解耦的工作区接口 `Workspace` 与 `Promoter`
- `contracts/memory.go`：零 LLM 分作用域记忆接口 `Memory`（`user`/`machine`/`project`）与预算受限 `Brief`
- `contracts/memory_snippet.go`：用户隔离短期片段记忆 `SnippetStore`（LRU + 硬 20 分钟 TTL 上限）与团队小组长 `CallerRole` 契约
- `contracts/tunnel.go`：P2P NAT 类型、打洞策略选择、`PeerTicket` Ed25519 签验与信令/审计/状态帧定义
- `contracts/metrics.go`：零外部依赖环形分位数（P50/P95/P99）、滑动窗口吞吐、队列/活跃会话 `MetricsRegistry` 与 Prometheus 导出
- `contracts/im_session.go`：IM 多轮活跃会话 `IMSession` 与 `IMSessionStore` 契约（30m 空闲 / 120KiB / 30 轮阈值）
- `contracts/im.go`：平台无关 IM 适配接口 `IM`（收消息/文件附件、发消息、就地 `Edit`、确认卡片）
- `contracts/routing.go`：IM 快捷路由契约、`ClientCapability`、`UserRouting`、`RoutingStore` 与机器 2 字母简称分配纯函数
- `contracts/workflow.go`：工作流偏好书 `WorkflowSpec`、`CompiledHook`、`WorkflowRun` 与 `WorkflowService` 契约
- `contracts/audit.go`：只追加审计事件 `AuditEvent` 与 `AuditSink`
- `contracts/services.go`：`Clock`、`Directory`/`DirectoryAdmin`/`UserTokenStore`、`TaskService`、`Broker`、`GrantStore`、`ConfirmGate`、`VCSAdmin` 接口
- `contracts/httpapi.go`：`meshctl <-> meshd` REST/WS/Xfer 路由常量、DTO 与 HTTP 状态码映射
- `contracts/fakes/*.go`：全接口内存参考实现（含 `grants.go` 单次 SHA-256 Grant 桩）
- `contracts/contracttest/suites.go`：真实模块必过的 4 套一致性测试（`RunDirectory`/`RunTaskService`/`RunWorkspace`/`RunMemory`）

### `cmd/` — 进程组装入口
- `cmd/meshd/{main,app,bootkey,http_api,user_api,xfer_api,observability,static/dashboard.html,...}.go`：云端单二进制组装、双端口 STUN、启动 RSA 密钥、Prometheus `/metrics` + `/v1/metrics/snapshot` + 零 CDN `/dashboard` 实时观测面板、REST 接口与清扫
- `cmd/meshagent/{main,config,dashboard,static/dashboard.html,service,register,peer}.go`：机器端守护进程入口（含回环 `/metrics` 与实时面板、P2P 端口/STUN 配置、`peer` 本机边缘授权签名管理、`mcp-stdio`/`mcp-config`/`service` 子模式与开机无网重试）
- `cmd/meshctl/main.go`：管理员与派单 CLI 入口，转调 `cli.Run`

### `cloud/` — 云端业务实现
- `cloud/identity/{identity,postgres,peer_policy_pg,bootkey_pg,usertoken_pg,routing_pg,im_session_pg}.go`：Postgres 目录服务，令牌/`ut_`/`/bind` SHA-256 哈希落库、写一次 `auth_pub_key` 钉扎与防篡改读重验 `peer_policy_manifests`、吊销回调、启动密钥分发策略、用户 IM 路由与活跃会话存储
- `cloud/broker/{broker,bootkey,origin,console,xfer,session,task_frames,rpc,mesh_tools,workflow_tools,snippet_tools,tunnel,tunnel_ticket,peer_policy}.go`：`/v1/machine/connect` WebSocket 会话、启动密钥 `Katieo` 握手、`OriginLocal`/`OriginTask` 鉴权、边缘 `PeerPolicyManifest` 验签广播与实时隧道回收、全双工 `/v1/console/attach` 与文件流中继、P2P 隧道信令协调/Ed25519 能力票据签发/实时吊销、观测指标采集与 `OnTaskTerminal` 回调
- `cloud/stun/{stun,stun_test}.go`：纯标准库轻量双端口 RFC 5389 UDP STUN 反射服务（IPv4/IPv6 `XOR-MAPPED-ADDRESS`）
- `cloud/scheduler/{scheduler,postgres,offers,leases,events}.go`：Postgres `SKIP LOCKED` 抢单、`(lease_holder,lease_epoch)` 栅栏、事件幂等与过期清扫
- `cloud/memory/{memory,postgres,snippets,snippets_pg,memory_test}.go`：Postgres `tsvector` + `pg_trgm` 检索、受 `BudgetBytes` 限制 `Brief` 编译与按用户隔离的 LRU/20m TTL 片段存储
- `cloud/imgw/{imgw,telegram,router,routing,routing_format,session,workflow,progress,confirm,bootkey_test}.go`：标准库 Telegram 长轮询网关（含启动密钥推送、`/key`、`/push`、`/mesh` `/clt` `/md` `/eft` `/ctx` `/new` 与工作流控制）、IM 会话按活跃度/长度复用与零 LLM 交接记忆、5s 节流编辑与档 2 确认卡片
- `cloud/workflow/{workflow,compiler,verdict,store,postgres,engine}.go`：零 LLM 云端工作流偏好书编译、`MESH_VERDICT` 解析与事件驱动 Hook 流引擎
- `cloud/vcs/{vcs,backend,guard,promote}.go`：`/git/` 裸仓库 Smart-HTTP（3 并发信号量、pre-CGI pkt-line 与 `pre-receive` 双重只追加防线及 `Promoter`）
- `cloud/xfer/{xfer,store,handler,gc}.go`：云端内容寻址磁盘暂存池（`HEAD/PUT/GET Range` 断点续传、3 并发信号量、8MiB/s 限速、4GiB 配额与 24h TTL GC）

### `machine/` & `cli/` — 机器端与命令行实现
- `machine/tunnel/{demux,stun,cert,punch,protocol,peer_store,lan_discovery,manager,signaling,streams,tunnel_test}.go`：洁净室同端口复用 UDP 打洞、持久化 Ed25519 mTLS 双向指纹钉扎 `quic-go` 直连隧道、业务空闲超时关闭与离线 `peers.json`/局域网发现重连
- `machine/daemon/{daemon,keystore,conn,tunnel,runner,subagent,mcp_http,mcp_stdio,tools,console,xfer,history,peer_policy,peer_policy_http,...}.go`：出站 WebSocket 重连续租、边缘签名 `peer_policy.json` 与对端钉扎缓存 `peer_policy_cache.json`、入站云端/P2P 本地强拦截、P2P 混合触发直连（云端断连保活 + 云端兜底）、`pendingInjections` 历史注入闭环与 `session_init` 捕获、本地 MCP 宿主与写后自动快照
- `machine/provider/{provider,console,mcp_config,catalog,agy,claude,codex,opencode,gemini,script,history,history_claude,history_codex,history_opencode,history_gemini,history_agy,job_windows,job_unix,provider_test,console_test,mcp_config_test,opencode_test,catalog_test,history_test}.go`：统一 MCP 多 CLI 翻译注入（AGY/Claude/Codex/OpenCode/Gemini/Script）、IDE/模型目录探测与 `--model`/`--effort` 映射、`OpenCode` 标志兼容、多客户端会话历史读取与安全 `fork` 注入、进程树托管交互式 `ConsoleSession` 与 Windows Job Object（`KILL_ON_JOB_CLOSE`）/ Unix 进程组清理
- `machine/wsclient/{wsclient,git,repo,trailers,offline,xfer,xfer_test}.go`：Git `--filter=blob:none` 部分克隆、`--no-cone` 稀疏检出、`SnapshotMeta` Trailer、`pending.jsonl` 离线补推与路径沙箱断点续传文件客户端
- `cli/{cli,client,commands,console,file,mcp_serve,ide_install,ide_store,ide_skill,cli_test,console_test,file_test,ide_test}.go` & `cli/skills/machine-mesh/SKILL.md`：`meshctl` 完整 REST 客户端、实时 `console attach`、文件传输 `file put|get|ls`、常驻 IDE MCP Server（`mcp-serve`）、`agyide`/`gptide`/`cursor`/`vscode` 一键配置、内嵌脱敏版注册机器使用 Skill 及全部子命令实现

### `deploy/`、`.github/`、`docs/` & `test/` — CI/CD、部署、文档与验收
- `.github/workflows/ci-deploy.yml`：每次 Push 跑 `gofmt`/`vet`/`test -race -p 1`（含 Postgres 16 Service）并交叉编译；`main` 经 SSH 自动部署探活
- `deploy/migrations/{0001_init.sql,...,0010_im_sessions.sql,0011_edge_peer_policies.sql,embed.go}`：Postgres 16 表结构（含 `machines.auth_pub_key` 写一次钉扎与 `peer_policy_manifests`）与嵌入式 SQL FS
- `deploy/postgres-2c2g.conf`、`deploy/docker-compose*.yml`、`deploy/observability/`：2C2G 部署配置（暴露 `3478/3479` UDP STUN）与可选外部监控机 Prometheus/Grafana 模板
- `docs/rfc/{0001-local-session.md,0002-console-channel.md,0003-file-transfer.md}`、`docs/mvp-security-check.md`：本机交互会话、交互式 console 与文件流通道 RFC 及四大系统不变量审计报告
- `test/unit/{broker,identity,imgw,memory,scheduler,vcs,workflow,xfer,fakes,wsclient}/*_test.go`：16 个模块黑盒单元测试与 `contracttest` 一致性套件测试
- `test/e2e/{p0_flow_test,helpers_test,pg_rest_helpers_test,mvp_real_test,binary_smoke_test,local_session_test,console_channel_test,file_transfer_test,workflow_hooks_test,snippet_memory_test,p2p_tunnel_observability_test,edge_peer_policy_test}.go`：P0 契约闭环、真栈 8 场景 E2E、本机会话、交互 console、文件流通道、云端 Hook 工作流、短期片段记忆/RBAC、P2P 隧道/观测指标闭环、边缘签名 PeerPolicy 自治防篡改闭环及真实三端二进制冒烟测试

### `.agents/` — Agent 工程配置
- `.agents/hooks.json` & `.agents/hooks/state_reminder.mjs`：新会话启动与上下文压缩时强制提醒回读 `.worktree/{design,progress,working}.md` 与 `Architecture.md`
- `.agents/skills/`：仅含 3 个一线编码执行 Skill（`test-driven-development`、`systematic-debugging`、`verification-before-completion`）
