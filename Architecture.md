# Architecture.md — 项目目录与文件功能索引

> 维护规则：仅用“一行一文件/目录”记录职责与关键入口；每个 Worktree 结束删除前，将 `.worktree/progress.md` 中的确定性结构变更合入本文件。

## 1. 运行形态与 2C2G 预算基线
- **拓扑**：`cmd/meshd`（2C2G 单进程，无 LLM，`GOMEMLIMIT=300MiB`）+ Postgres 16（`<= 400MiB`，`MaxConns=20`）+ 裸 Git（`<= 3` 并发 Pack，`<= 600MiB`） ↔ 机器端 `cmd/meshagent`（专用系统账户、无沙箱、出站 WebSocket + `/git/`）。

## 2. 目录与文件索引

### `contracts/` — 冻结契约层（协调者独占，仅依赖标准库）
- `contracts/ids.go`：实体前缀 ULID 生成与校验（`UserID`/`MachineID`/`TaskID`/`ProjectID`/`TransferID` 等）及内容寻址 `ChangesetID`
- `contracts/errors.go`：线协议错误码 `*Error`；区分可重试（`machine_offline`/`unavailable`）与禁自动重放（`outcome_unknown`）
- `contracts/task.go`：任务状态转移表 `TaskTransitions`、租约栅栏 `Lease{Holder,Epoch}`、`OnLeaseExpiry`、输出字节上限常量
- `contracts/policy.go`：50 人权限纯函数（`CanDispatch`/`CheckSubmit`/`CheckDelegate`/`AuthorizeCall`/`AuthorizeTransfer`/`CanConfirm`/`CanCancel`）
- `contracts/control.go`：`/v1/machine/connect` WebSocket `Envelope` 帧与控制消息定义（含 `boot.key`/`auth.challenge`/`auth.response`、`XferOffer`/`XferDone` 与 `CallOrigin`）
- `contracts/bootkey.go`：服务端每次启动生成的 RSA-2048 密钥对、`Katieo` 挑战加解密、密钥校验与分发契约接口
- `contracts/mcp.go`：暴露给权威 Agent 的本地、控制台与跨机文件流 MCP 工具参数结构体及 JSON Schema（`ToolSpecs`）
- `contracts/xfer.go`：云端内容寻址暂存与 HTTP 分块续传契约（`TransferRecord`、`TransferService`、32KiB/8MiBps/24h/4GiB 限额常量）
- `contracts/workspace.go`：与底层 VCS 解耦的工作区接口 `Workspace` 与 `Promoter`
- `contracts/memory.go`：零 LLM 分作用域记忆接口 `Memory`（`user`/`machine`/`project`）与预算受限 `Brief`
- `contracts/im.go`：平台无关 IM 适配接口 `IM`（收消息/文件附件、发消息、就地 `Edit`、确认卡片）
- `contracts/audit.go`：只追加审计事件 `AuditEvent` 与 `AuditSink`
- `contracts/services.go`：`Clock`、`Directory`/`DirectoryAdmin`/`UserTokenStore`、`TaskService`、`Broker`、`GrantStore`、`ConfirmGate`、`VCSAdmin` 接口
- `contracts/httpapi.go`：`meshctl <-> meshd` REST/WS/Xfer 路由常量、DTO 与 HTTP 状态码映射
- `contracts/fakes/*.go`：全接口内存参考实现（含 `grants.go` 单次 SHA-256 Grant 桩）
- `contracts/contracttest/suites.go`：真实模块必过的 4 套一致性测试（`RunDirectory`/`RunTaskService`/`RunWorkspace`/`RunMemory`）

### `cmd/` — 进程组装入口
- `cmd/meshd/{main,app,bootkey,http_api,user_api,xfer_api,xfer_api_test,migrate,audit_pg,grants_pg,meshd_test,user_api_test,bootkey_test}.go`：云端单二进制组装、启动 RSA 密钥生成与下发、内嵌幂等 SQL 迁移、Postgres 审计/Grant、管理员、`/v1/user/*`、`/v1/console/attach` 与 `/v1/xfer/*` REST 接口与租约/暂存清扫
- `cmd/meshagent/{main,config,service,register,register_test,service_test}.go`：机器端守护进程入口（支持 `mcp-stdio`/`mcp-config`/`service install|uninstall|start|stop|status` 子模式、`-config` 持久化 `agent.json` 与滚动日志、`-clis` 多 CLI 自动探测注册、`-key` 密钥文件 `Katieo` 解密自注册及开机无网退避重试、本地 `machine.json`/`mesh.key` 持久化及 `wsclient.NewGit` / `-inmemory` 切换）
- `cmd/meshctl/main.go`：管理员与派单 CLI 入口，转调 `cli.Run`

### `cloud/` — 云端业务实现
- `cloud/identity/{identity,postgres,bootkey_pg,usertoken_pg}.go`：Postgres 目录服务，令牌、`ut_` 用户令牌与一次性 `/bind` 码 SHA-256 哈希落库、吊销回调及启动密钥分发策略管理
- `cloud/broker/{broker,bootkey,origin,console,xfer,session,rpc,mesh_tools}.go`：`/v1/machine/connect` WebSocket 会话、启动密钥 `Katieo` 握手与老机器自动推送、`OriginLocal`/`OriginTask` 鉴权、全双工 `/v1/console/attach` 与文件流 `XferOffer/XferDone` 中继、`TaskOffer` 广播、`Hop<=1` 跨机调用路由与 `MsgKill`
- `cloud/scheduler/{scheduler,postgres,offers,leases,events}.go`：Postgres `SKIP LOCKED` 抢单、`(lease_holder,lease_epoch)` 栅栏、事件幂等与过期清扫
- `cloud/memory/{memory,postgres,memory_test}.go`：Postgres `tsvector` + `pg_trgm` 检索与严格受 `BudgetBytes` 限制的 `Brief` 编译
- `cloud/imgw/{imgw,platform,router,progress,confirm}.go`：平台无关 IM 网关（`/bind`/`/task`/`/chat`、5s 节流编辑、档 2 确认签发 `Grant`）与 `MultiIM` 多适配器路由、`POST /im/webhook/<platform>` 入口
- `cloud/imgw/{telegram,matrix,onebot,feishu}.go`：Telegram 长轮询、Matrix `/sync`、OneBot v11（QQ）与飞书/Lark Webhook 适配器
- `cloud/imgw/{message_structure,telegram_card,telegram_picker,machine_picker}.go`：入站消息归一、Telegram 卡片富文本、平台无关按钮与机器选择
- `cloud/imgw/{result,rich,rich_notify,documents,routes}.go`：平台能力与结果渲染、`RichMessage` 富消息按适配器降级（Telegram entities / Matrix HTML / 飞书卡片 / 纯文本）与贴纸别名、文档收发、按任务恢复会话和话题路由
- `cloud/vcs/{vcs,backend,guard,promote}.go`：`/git/` 裸仓库 Smart-HTTP（3 并发信号量、pre-CGI pkt-line 与 `pre-receive` 双重只追加防线及 `Promoter`）
- `cloud/xfer/{xfer,store,handler,gc}.go`：云端内容寻址磁盘暂存池（`HEAD/PUT/GET Range` 断点续传、3 并发信号量、8MiB/s 限速、4GiB 配额与 24h TTL GC）

### `machine/` & `cli/` — 机器端与命令行实现
- `machine/daemon/{daemon,keystore,conn,runner,subagent,mcp_http,mcp_stdio,tools,console,xfer,rich,telegram_chat,daemon_test,local_mcp_test,console_test,xfer_test,fallback_test}.go`：出站 WebSocket 重连续租、最新启动密钥文件持久化（`mesh.key`）与 `Katieo` 握手、`127.0.0.1:0` JSON-RPC MCP 宿主（含 `/mcp/local` + `-local` 自轮换桥接）、交互式 console 与跨机文件流工具/Offer 处理及写后自动快照、provider 失败回退；`rich.go`/`telegram_chat.go` 解析回复 JSON 并经 `EventRich` 上送
- `machine/daemon/skills/{rich-reply,telegram-chat}/SKILL.md`：注入权威 CLI 的回复格式说明（`embed`）
- `machine/provider/{provider,console,mcp_config,agy,claude,codex,opencode,gemini,script,job_windows,job_unix,provider_test,console_test,mcp_config_test,opencode_test}.go`：统一 MCP 多 CLI 翻译注入（AGY/Claude/Codex/OpenCode/Gemini/Script）、IDE 探测与 `OpenCode` 标志兼容、进程树托管交互式 `ConsoleSession` 与 Windows Job Object（`KILL_ON_JOB_CLOSE`）/ Unix 进程组清理
- `machine/wsclient/{wsclient,git,repo,trailers,offline,xfer,xfer_test}.go`：Git `--filter=blob:none` 部分克隆、`--no-cone` 稀疏检出、`SnapshotMeta` Trailer、`pending.jsonl` 离线补推与路径沙箱断点续传文件客户端
- `cli/{cli,client,commands,console,file,mcp_serve,ide_install,ide_store,ide_skill,cli_test,console_test,file_test,ide_test}.go` & `cli/skills/machine-mesh/SKILL.md`：`meshctl` 完整 REST 客户端、实时 `console attach`、文件传输 `file put|get|ls`、常驻 IDE MCP Server（`mcp-serve`）、`agyide`/`gptide`/`cursor`/`vscode` 一键配置、内嵌脱敏版注册机器使用 Skill 及全部子命令实现

### `deploy/`、`.github/`、`docs/` & `test/` — CI/CD、部署、文档与验收
- `.github/workflows/ci-deploy.yml`：每次 Push 跑 `gofmt`/`vet`/`test -race -p 1`（含 Postgres 16 Service）并交叉编译；`main` 经 SSH 自动部署探活
- `deploy/migrations/{0001_init.sql,0002_mvp.sql,0003_boot_key.sql,0003_telegram_chat_card.sql,0004_boot_key_policy.sql,0005_user_tokens.sql,0006_transfers.sql,embed.go}`：Postgres 16 表结构、GIN/部分索引、`grants`/`schema_migrations` 表、已连机器/IM 会话、`tasks.reply_format` 列、用户密钥策略、`user_tokens`、`transfers` 及嵌入式 SQL FS
- `deploy/postgres-2c2g.conf`、`deploy/docker-compose*.yml`、`deploy/Dockerfile*`、`deploy/meshd.service`、`deploy/demo-mvp.ps1`：2C2G 部署配置与 Windows 一键 MVP 演示脚本
- `docs/rfc/{0001-local-session.md,0001-telegram-chat-card.md,0002-console-channel.md,0003-file-transfer.md}`、`docs/mvp-security-check.md`：本机交互会话、`/chat` 卡片与 `/rich` 富消息回复格式、交互式 console 与文件流通道 RFC 及四大系统不变量审计报告
- `test/unit/{broker,identity,imgw,scheduler,vcs,xfer,fakes,wsclient}/*_test.go`：14 个模块黑盒单元测试与 `contracttest` 一致性套件测试
- `test/e2e/{p0_flow_test,helpers_test,pg_rest_helpers_test,mvp_real_test,binary_smoke_test,local_session_test,console_channel_test,file_transfer_test}.go`：P0 契约闭环、真栈 8 场景 E2E、本机会话、交互 console、文件流通道闭环及真实三端二进制冒烟测试

### `.agents/` — Agent 工程配置
- `.agents/hooks.json` & `.agents/hooks/state_reminder.mjs`：新会话启动与上下文压缩时强制提醒回读 `.worktree/{design,progress,working}.md` 与 `Architecture.md`
- `.agents/skills/`：仅含 3 个一线编码执行 Skill（`test-driven-development`、`systematic-debugging`、`verification-before-completion`）
