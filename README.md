# Machine Mesh (`ssrconncter`)

[![License: AGPLv3](https://img.shields.io/badge/License-AGPLv3-blue.svg)](LICENSE)

以**机器（Machine）为注册与调度单元**的双层 Agent 协作网络：
- **云端（`meshd`）**：单二进制运行于 **2 核 2G** 美国服务器（无云端 LLM），负责机器注册与 WebSocket 控制通道、跨机 MCP 网关路由、50 人团队权限与配额调度、零 LLM 长期记忆检索（Postgres FTS + `pg_trgm`）、以及类 Scion 服务端版本控制底座（v1 基于裸 Git + 只追加 Hook + 并发限流）。
- **机器端（`meshagent`）**：运行在各成员电脑的**专用 OS 用户**下（无容器沙箱，靠每次写操作自动生成不可变 Changeset 快照 + 分级短期凭证兜底），既作为本机权威控制台 / 类 Multica CLI 的 MCP Server，又通过云端 Broker 安全调用或委派其他机器。
- **入口（Telegram + `meshctl`）**：团队成员通过 Telegram Bot（长轮询，免费，无需公网 Webhook 域名）绑定身份、派单、接收合并进度，并对档 2 外部副作用动作点击确认卡片。

---

## 目录结构与多 Agent 目录所有权

| 目录 | 负责角色 | 说明 |
|---|---|---|
| `contracts/` | 协调者独占 | 冻结契约：ID、协议帧、任务状态机、错误码、权限策略、MCP 工具 Schema |
| `contracts/fakes/` | 协调者独占 | 全内存参考实现（并行开发桩 & 行为规范） |
| `contracts/contracttest/` | 协调者独占 | 一致性验收测试套件（真实实现必须通过对应 `Run*` 套件） |
| `cmd/meshd/` | 协调者 | 云端单二进制入口 |
| `cmd/meshagent/` | Daemon Agent | 机器端守护进程入口 |
| `cmd/meshctl/` | Daemon Agent | 管理员与运维命令行入口 |
| `cloud/identity/` | Broker Agent | 50 人用户、角色、Telegram `/bind` 一次性码、机器令牌与吊销 |
| `cloud/broker/` | Broker Agent | WebSocket 控制通道、`mesh_machine_call` 转发、Per-peer ACL、紧急停止 |
| `cloud/scheduler/` | Scheduler Agent | Postgres `SKIP LOCKED` 任务队列、Fencing Epoch 租约、亲和调度、每人并发配额 |
| `cloud/memory/` | Memory Agent | 引用 Changeset 的长期记忆存储与预算受限摘要编译 |
| `cloud/imgw/` | IM Agent | IM 平台无关接口 + Telegram 长轮询与确认卡片 |
| `cloud/vcs/` | Workspace Agent | 裸 Git Smart-HTTP 服务、只追加 Hook、3 并发 Pack 限流 |
| `machine/daemon/` | Daemon Agent | 出站长连接、租约续期、本机 MCP Server（控制台 + CLI + 工作区 + Mesh） |
| `machine/provider/` | Daemon Agent | Claude Code / Codex CLI 适配层（事件归一、Windows Job Object 进程树清理） |
| `machine/wsclient/` | Workspace Agent | 部分克隆（`--filter=blob:none`）、稀疏检出、写后自动 Snapshot、离线缓冲 |
| `cli/` | Daemon Agent | `meshctl` 子命令实现 |
| `deploy/` | QA Agent | 2C2G Docker Compose、Postgres 400MB 调优配置、初始化 SQL、systemd 单元 |
| `test/e2e/` | QA Agent | 端到端闭环验收测试与故障注入 |
| `docs/` | 协调者 | 架构说明、ADR 决策记录、RFC 模板、P1 多 Agent 任务书 |

---

## 快速验证（本地开发）

```powershell
# 运行全部契约测试、一致性测试套件与 P0 端到端全链路测试
go test -v ./...

# 编译三个核心二进制（云端 meshd、机器端 meshagent、管理端 meshctl）
go build -o bin/meshd.exe ./cmd/meshd
go build -o bin/meshagent.exe ./cmd/meshagent
go build -o bin/meshctl.exe ./cmd/meshctl
```

## 文档导航

- [Agent 协作与提交规范（AGENTS.md）](AGENTS.md)
- [整体架构与编码风格设计规范（Design.md）](Design.md)
- [目录与文件功能索引（Architecture.md）](Architecture.md)
- [ADR 0001：云端 Broker 单向出站拓扑](docs/adr/0001-broker-topology.md)
- [ADR 0002：类 Scion 工作区抽象与 v1 Git 后端](docs/adr/0002-workspace-scion-abstraction.md)
- [ADR 0003：`outcome_unknown` 与 Fencing Epoch 租约](docs/adr/0003-outcome-unknown-and-fencing.md)
- [ADR 0004：无沙箱模型下的分级凭证与只追加快照](docs/adr/0004-no-sandbox-tiered-credentials.md)
- [P1 多 Agent 并行开发任务书](docs/agents/p1-briefs.md)

## 开源协议

Copyright (C) 2026 Ackenieo.

本项目基于 [GNU Affero General Public License v3.0 (AGPLv3)](LICENSE) 开源。
