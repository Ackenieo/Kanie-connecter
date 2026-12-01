# Design.md — Machine Mesh (`ssrconncter`) 整体架构与编码风格设计规范

> 本文档由 `AGENT.md` 直接引用，是所有参与开发的 Agent 与工程师必须遵守的**架构蓝图与代码风格唯一标准**。任何模块的设计与代码实现如与本文冲突，以本文为准。

---

## 第一部分：整体架构设计（System Architecture）

### 1. 架构形态：云端模块化单体 + 边缘自治守护进程

系统拒绝在云端拆分微服务（2 核 2G 承受不起多进程开销与分布式事务），采用**云端单二进制模块化单体（`meshd`）+ 机器端单二进制守护进程（`meshagent`）**的双层网格架构：

```
Telegram 用户  /  meshctl 管理员
       │ 长轮询 / HTTP API
       ▼
┌─────────────────── Cloud: cmd/meshd (2 vCPU / 2 GiB, 无 LLM) ───────────────────┐
│  cloud/imgw       IM 网关：身份绑定、命令路由、5s 节流进度编辑、档 2 确认卡片     │
│  cloud/identity   50 人目录：用户角色、机器归属、SHA-256 令牌、Per-peer ACL       │
│  cloud/scheduler  调度内核：SKIP LOCKED 抢单、Epoch 栅栏租约、亲和排序、用户配额   │
│  cloud/memory     记忆底座：tsvector + pg_trgm 检索、按预算编译 Brief（零 LLM）   │
│  cloud/broker     信令中枢：出站 WebSocket 会话表、跨机 MCP 鉴权转发、Kill Switch │
│  cloud/vcs        版本底座：裸 Git Smart-HTTP、只追加 Hook、3 并发 Pack 信号量    │
└──────────────┬───────────────────────────────────────────────────┬──────────────┘
               │ (1) 控制与工具通道: WebSocket JSON Envelope         │ (2) 工作区数据通道: /git/ Smart-HTTP
               ▼                                                   ▼
┌────────────────── Machine: cmd/meshagent (专用 OS 用户，无容器沙箱) ─────────────┐
│  machine/daemon    出站重连状态机、心跳续租、本地 MCP Server（暴露 ToolSpecs）     │
│  machine/provider  厂商 CLI 适配（Claude Code / Codex 事件归一、Job Object 清理） │
│  machine/wsclient  --filter=blob:none 部分克隆、稀疏检出、写后自动快照、离线缓冲   │
└─────────────────────────────────────────────────────────────────────────────────┘
```

### 2. 严格单向依赖铁律（Acyclic Dependency Rule）

仓库自顶向下仅允许三层单向依赖，**严禁反向依赖与同层横向耦合**：

1. **组装层（`cmd/meshd`, `cmd/meshagent`, `cmd/meshctl`）**：唯一允许同时引用多个业务实现包并完成依赖注入（Wiring）的入口。
2. **领域实现层（`cloud/*`, `machine/*`, `cli/`）**：
   - `cloud/*` 与 `machine/*` **绝对禁止互相 import**。
   - `cloud/` 下的兄弟包（`broker`、`identity`、`scheduler`、`memory`、`imgw`、`vcs`）之间**禁止互相 import 具体包**；跨模块调用只准依赖 `contracts` 中的接口（如 `contracts.Directory`、`contracts.TaskService`、`contracts.Broker`）。
3. **冻结契约层（`contracts/`）**：仅依赖 Go 标准库，定义所有跨模块 ID、线协议结构、状态转移表、错误码、权限纯函数与服务接口。

### 3. 双通道隔离与跨机交接设计

- **控制信令与工作区数据彻底分流**：WebSocket 只承载小体积控制帧与工具调用参数/截断结果（`<= 64 KiB`），代码树与历史快照只走 `/git/` 内容寻址通道，防止大包阻塞心跳导致误判掉线。
- **以 Changeset 为跨机交接原语**：机器 A 委派机器 B（`mesh_delegate`）时，网络上不拷贝工作目录，只传 `BaseChangeset` ID + 任务说明；机器 B 通过部分克隆与 `sparse-checkout` 按需拉取目标子目录，完成后返回新 `ChangesetID`。
- **计算下沉保护 2C2G 云端**：Diff 生成、代码合并、记忆压缩等消耗 CPU/内存或需要 LLM 的工作全部下沉到领单机器执行；云端仅执行索引级 SQL、信令路由与 Git 引用合法性校验。

---

## 第二部分：编码风格与工程规范（Coding Style & Standards）

### 1. 深模块与包组织规范（Deep Modules）

- **窄接口、深实现**：每个业务包对外暴露极简 API（`Config`、`Deps`、`New(...)` 及契约接口方法），把状态表、重连状态机、SQL 细节全部设为包内私有（小写开头）。
- **拒绝垃圾桶包**：严禁创建 `util`、`common`、`helper`、`misc`、`types` 等无领域语义的包；跨端共享契约归 `contracts/`，包内辅助函数就近放在所属业务包内。
- **零全局可变状态**：禁止包级全局变量、单例连接池或带副作用的 `init()`；时钟（统一注入 `contracts.Clock`）、文件根目录、网络监听地址、并发上限全部通过配置显式注入。
- **文件体量与拆分**：单文件目标 **<= 400 行**（硬上限 **600 行**），单函数目标 **<= 60 行**、缩进层级 **<= 3 层**（优先使用 Guard Clauses 早返回）。推荐包内按职责拆分为：
  - `<pkg>.go`：配置、结构体定义、构造函数与公开方法骨架；
  - `store.go` / `queries.go`：SQL 语句与行扫描映射；
  - `loop.go` / `handler.go`：后台协程循环或 HTTP/WebSocket 处理；
  - `<pkg>_test.go`：接入 `contracttest` 套件与模块边界测试。

### 2. 错误处理与错误码规范

- **边界必带契约错误码**：所有实现了 `contracts` 接口的方法，返回给调用方的错误**必须**是用 `contracts.Errorf(contracts.CodeXxx, "...")` 构造的 `*contracts.Error`（或透传上游已是 `*contracts.Error` 的错误）。
- **按码判定而非按文本判定**：分支判断一律使用 `contracts.IsCode(err, contracts.CodeLeaseLost)` 或 `contracts.CodeOf(err)`，严禁 `strings.Contains(err.Error(), ...)`。
- **上下文包装与脱敏**：包内辅助函数使用 `fmt.Errorf("vcs.openRepo %s: %w", proj, err)` 保留调用链；对外暴露到线协议的 `Error.Message` 必须简洁明确，不得泄露 SQL 原文、服务器绝对路径或凭据片段。
- **禁止静默吞错**：不允许无注释的 `_ = something()`；确属最佳努力（Best-Effort）的操作（如连接已断开时回写关闭帧）须明确注释原因。

### 3. Go 并发与资源生命周期规范

- **结构化并发（谁创建谁等待）**：每个后台协程必须绑定 `ctx context.Context` 并在宿主 `Close/Shutdown` 时通过 `sync.WaitGroup` 或 `errgroup.Group` 确认退出，严禁泄漏悬空协程。
- **锁内零 I/O 铁律**：`sync.Mutex` / `sync.RWMutex` 临界区内只允许操作纯内存数据结构；**严禁在持锁状态下执行网络读写、SQL 查询、磁盘操作、子进程调用或向可能满载的 Channel 发送数据**。
- **有界缓冲与背压**：所有队列/Channel 必须显式指定合理容量上限；当对端消费过慢或 Git Pack 信号量满载时，结合 `ctx` 超时快速返回 `CodeUnavailable`，绝不在内存中无限堆积。

### 4. PostgreSQL 与数据层规范

- **原生显式 SQL，禁用重型 ORM**：统一使用 `pgx`（或标准库 `database/sql` + `pgx/v5/stdlib`）手写参数化 SQL（`$1, $2`），禁止引入 GORM 等反射式 ORM。
- **原子栅栏与无锁排队**：
  - 抢单必须使用单事务 `SELECT ... FOR UPDATE SKIP LOCKED`；
  - 租约持有者状态更新必须在单条 `UPDATE ... WHERE id = $1 AND lease_holder = $2 AND lease_epoch = $3` 中完成，检查 `RowsAffected == 0` 时区分 `CodeNotFound` 与 `CodeLeaseLost`。
- **连接与超时纪律**：每次数据库调用必须传入带截止时间的 `ctx`；及时 `defer rows.Close()` 并检查 `rows.Err()`；严禁在事务打开期间发起网络 RPC 或等待外部输入（如 Telegram 响应）。

### 5. 命名、日志与注释规范

- **命名**：遵循标准 Go `MixedCaps`，首字母缩写保持全大写或全小写一致（`TaskID`、`MachineID`、`imChat`、`aclRules`、`vcsServer`、`mcpHandler`）。接口方法名优先与 `contracts` 完全对齐。
- **结构化日志**：统一使用标准库 `log/slog`，固定字段键名：`task_id`、`machine_id`、`user_id`、`project_id`、`changeset_id`、`epoch`、`call_id`、`err`。**严禁打印明文 Bearer Token、一次性绑定码、Grant 或 Telegram Bot Token**。
- **高信噪比注释**：导出类型与包头 `doc.go` 写清职责与不变量；行内注释只写 **Why**（设计权衡、协议微妙处、Windows 平台坑），删除一切复述代码逻辑的无意义注释。

### 6. 测试规范（Deterministic & Race-Free）

- **先过契约套件，再补边界表驱动测试**：存储与核心服务包的 `_test.go` 第一件事是挂载 `contracts/contracttest.Run*`；随后用表驱动测试（`tests := []struct{ name string; ... }`）覆盖异常分支。
- **时间可控、零 `time.Sleep`**：凡涉及租约过期、心跳超时、确认超时的逻辑，一律通过 `contracts.Clock`（测试中注入 `fakes.NewClock()`）推进时间，禁止靠 `time.Sleep` 拼凑脆弱测试。
