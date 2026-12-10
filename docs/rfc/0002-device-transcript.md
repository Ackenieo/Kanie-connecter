# RFC 0002 — 设备通信文字日志（Transcript）

- **提议 Agent**：coordinator
- **影响目录与角色**：`contracts/`（新增 `transcript.go`、`audit.go`/`mcp.go` 小改）、`cloud/broker/`（捕获 + 检索 + `mesh_log_search`）、`cloud/transcript/`（新角色 `transcript` 自有目录）、`machine/daemon/`（透传检索工具）、`cmd/meshd/`（装配 + 管理查询）、`cmd/meshctl/`（`logs` 子命令）、`deploy/migrations/`、`contracts/{fakes,contracttest}/`；日志是旁路，新增线协议消息与 Tier0 工具但不改既有消息语义。
- **动机**：`audit_events` 只存安全决策摘要（≤4KiB、语义化），`task_events` 只存任务生命周期；设备间经由 broker 的帧原文（call/mesh 参数与结果、task.result、confirm 等）目前无持久化，排障与追责缺黑匣子。

## 1. 范围

- 记录所有经云端转发的设备↔云端文本帧，入站、出站各一条；machine↔machine 的 `call.*` / `mesh.*` 经 broker 时同样被两侧记录。
- 仅文字：`text_body` 存帧 payload 的规范化 JSON；git pack、附件等二进制不入库。
- 不记录：人↔云端 Telegram 对话（`cloud/imgw`）；`heartbeat`/`heartbeat.ack` 逐帧不入库，改为每 5 分钟聚合一行 `session.stats`（在线/负载/运行任务数）。
- git 数据通道 P2：`cloud/vcs` 上报 `git.op` 元数据（方法、路径、ref、字节数、状态），不记 pack 内容。
- 检索：权限 scope 内做双索引全文检索（`tsvector('english')` + `pg_trgm`），RRF 融合排序，只回片段；用于「看完 Brief 后按需查证」，不替代 Brief、不自动写回 Memory。
- 前提：今天无设备直连，`cloud/broker` 是唯一流量汇聚点；日志失败绝不改变投递语义（旁路 best-effort）。

## 2. 契约（`contracts/transcript.go`，仅 stdlib）

```go
const PrefixTranscript = "trn_"
const (
    MaxTranscriptRecordBytes       = 8 << 10
    DefaultTranscriptRetentionDays = 7
)

type Direction string // in | out | sys（sys=握手/会话/聚合等合成行）
type TranscriptKind string // frame | session | git.op

type TranscriptRecord struct {
    ID             TranscriptID   `json:"id"`
    At             time.Time      `json:"at"`      // 云端捕获时钟
    Seq            uint64         `json:"seq"`     // 会话内单调序
    Session        string         `json:"session"`
    Direction      Direction      `json:"direction"`
    Kind           TranscriptKind `json:"kind"`
    From           MachineID      `json:"from,omitempty"` // 逻辑端点；relay 用 caller/target 重写
    To             MachineID      `json:"to,omitempty"`
    MsgType        MsgType        `json:"msg_type,omitempty"`
    ReplyTo        MessageID      `json:"reply_to,omitempty"`
    Task           TaskID         `json:"task,omitempty"`
    User           UserID         `json:"user,omitempty"` // task.CreatedBy / call.OnBehalfOf
    Call           ToolCallID     `json:"call,omitempty"`
    Tool           string         `json:"tool,omitempty"`
    Text           string         `json:"text"`    // 脱敏+截断后的 payload JSON
    SHA256         string         `json:"sha256"`  // 脱敏后、截断前全文摘要
    TruncatedBytes int            `json:"truncated_bytes,omitempty"`
    Redactions     int            `json:"redactions,omitempty"`
}

type TranscriptQuery struct {
    Task     TaskID
    Machine  MachineID // 匹配 from 或 to
    MsgTypes []MsgType
    Since, Until time.Time
    Limit    int // 默认 100；admin ≤500，机器 ≤20（§7）
}

// 读侧权限：scope 只能由 ResolveTranscriptScope 产出（§7），handler 不得手搓。
type TranscriptView string // self | peer | task | machine | user | all

// TranscriptSubject 由 broker 按当前身份/ACL 组装；P2 再补读授权 grant。
type TranscriptSubject struct {
    Kind    string // machine | user | admin
    Machine Machine
    User    User
    Peers   []PeerRule
    Tasks   []Task // 主体 Assigned/Holder 的任务（M2 校验父任务用）
}

func ResolveTranscriptScope(sub TranscriptSubject, q TranscriptQuery) (TranscriptScope, error)

type TranscriptScope struct {
    View    TranscriptView
    Subject string    // MachineID / UserID / "admin"
    Machine MachineID // peer/task/machine 视图的目标机器
    Task    TaskID    // 委派子任务视图
    Kinds   []TranscriptKind
    Types   []MsgType
}

func (s TranscriptScope) Allows(rec TranscriptRecord) bool // 与 SQL 谓词同源的唯一判定

const MaxTranscriptQueryBytes = 256

type TranscriptSearchQuery struct {
    Text         string
    Task         TaskID
    Machine      MachineID
    Project      ProjectID
    Session      string
    Kinds        []TranscriptKind
    Since, Until time.Time
    Limit        int // 默认 10，上限 50
}

type TranscriptHit struct {
    Record  TranscriptRecord `json:"record"`
    Snippet string           `json:"snippet"` // ≤512B，含命中词前后文
    Score   float64          `json:"score"`   // RRF 融合分
}

// Append 仅追加、best-effort：有界队列满时丢记录并返回 CodeUnavailable，绝不阻塞 broker。
type Transcript interface {
    Append(ctx context.Context, rec TranscriptRecord) error
    // Query 必须携带 ResolveTranscriptScope 产出的 scope；空 scope 一律 CodeDenied。
    Query(ctx context.Context, scope TranscriptScope, q TranscriptQuery) ([]TranscriptRecord, error)
    // Search 同样强制 scope；双索引 RRF 检索，只返回片段（§8）。
    Search(ctx context.Context, scope TranscriptScope, q TranscriptSearchQuery) ([]TranscriptHit, error)
}
```

- 展示层可压缩成 `source → destination @ time [id] context` 五元组；落库与授权必须用列式字段，`context`/`text` 永远不作为授权输入。
- 不存反规范化副本：`project` 由 `task` 关联（`transcripts.task_id → tasks.project_id`）得出；`user` 保留，它是 U0 鉴权与索引键，且部分帧无 task。
- 无 Update/Delete；保留期靠 DROP 分区（与 `AuditSink` 同策略）。
- `q` 只是过滤意图，`scope` 是授权上限；存储层取交集，调用方不能直接指定 view。
- ID 前缀 `trn_`，`transcripts` 表 `PRIMARY KEY (at, id)`。

## 3. 存储（`deploy/migrations/0003_transcript.sql`）

```sql
CREATE TABLE transcripts (
    id TEXT NOT NULL, at TIMESTAMPTZ NOT NULL, seq BIGINT NOT NULL,
    session TEXT NOT NULL, direction TEXT NOT NULL CHECK (direction IN ('in','out','sys')),
    kind TEXT NOT NULL CHECK (kind IN ('frame','session','git.op')),
    from_machine TEXT NOT NULL DEFAULT '', to_machine TEXT NOT NULL DEFAULT '',
    msg_type TEXT NOT NULL DEFAULT '', reply_to TEXT NOT NULL DEFAULT '',
    task_id TEXT NOT NULL DEFAULT '', user_id TEXT NOT NULL DEFAULT '',
    call_id TEXT NOT NULL DEFAULT '', tool TEXT NOT NULL DEFAULT '',
    text_body TEXT NOT NULL DEFAULT '',
    tsv TSVECTOR GENERATED ALWAYS AS (to_tsvector('english', text_body)) STORED,
    sha256 BYTEA NOT NULL, truncated_bytes INT NOT NULL DEFAULT 0,
    redactions INT NOT NULL DEFAULT 0,
    PRIMARY KEY (at, id)
) PARTITION BY RANGE (at);
CREATE INDEX idx_transcripts_task ON transcripts (task_id, at);
CREATE INDEX idx_transcripts_from ON transcripts (from_machine, at);
CREATE INDEX idx_transcripts_to   ON transcripts (to_machine, at);
-- 两套检索索引只覆盖有内容的帧，省磁盘与写入放大（§8）。
CREATE INDEX idx_transcripts_tsv  ON transcripts USING GIN (tsv)
    WHERE kind = 'frame';
CREATE INDEX idx_transcripts_trgm ON transcripts USING GIN (text_body gin_trgm_ops)
    WHERE kind = 'frame';
```

- 依赖 `pg_trgm`（与 `memories` 共用扩展）；`english` 配置做词干（run/running），trigram 覆盖路径、标识符与中文子串。
- 日分区 `transcripts_YYYYMMDD`，janitor 预建次日分区、DROP 超期分区；放 `deploy/` 定时脚本（与 audit 同为 out-of-band），不引入 meshd 常驻协程。
- 应用角色仅 `INSERT, SELECT`；索引随分区创建/删除，冷分区不参与检索。
- `user_id` 列 P1 只写不查，U0 `/logs` 上线时再补 `(user_id, at)` 索引，避免现在多背一个写放大。

## 4. 捕获点与顺序

- 入站：`broker.readLoop` 解码后、`dispatchFrame` 前记一条 `Direction=in, Kind=frame`；未知类型也记后再回错。
- 出站：`session.writerLoop` 中 `wsjson.Write` 成功后记一条（含 `writeKillAndClose` 的 kill 帧）——落库内容即线上内容。
- 握手/会话：`handleConnect` 显式记 `hello` / `welcome`；建连、断线、5 分钟心跳聚合各记 `Kind=session` 行（`MsgType` 为空）：`session.open` / `session.closed` / `session.stats`。合成行同样写 `from_machine`/`to_machine`，供读侧 M0 命中。
- `Seq` 每会话原子自增；查询按 `(at, id)` 稳定排序；`At` 用云端时钟，不信任客户端 `Envelope.At`。
- 逻辑端点由 payload 解码重写：`call.invoke` → `From=Caller,To=目标`；`call.response` 用 call 注册表反查 caller；`task.*`/`mesh.*` 用 task/holder 补齐 `Task`/`User`。

## 5. 脱敏、截断与完整性

- JSON key 命中 needles（`token|secret|password|authorization|api_key|private_key|grant|cookie|credential`，大小写不敏感）→ 值替换为 `"[redacted]"`，累计 `Redactions`。
- 脱敏后的文本按 UTF-8 边界截到 8KiB，`TruncatedBytes` 记录丢弃的字节数；`SHA256` 取脱敏后全文。
- 日志是旁路副本：原帧不做任何修改；绝不落 machine token / bot token / grant / Authorization（本就不在 payload，`console_exec.env` 按 key 脱敏）。

## 6. 背压与故障

- 单写协程 + 有界 ring（2048 条，最坏 ~16MiB），批量 200 条/1s 用 `pgx.Batch` 落库，`ctx` 5s 超时。
- 热路径（readLoop/writerLoop）只做单帧 ≤64KiB 的脱敏与截断 + 非阻塞入队，DB I/O 全在写协程。
- 队列满：丢弃当前记录、`dropped_total` 计数 + `slog.Warn`，`Append` 返回 `CodeUnavailable`；broker 忽略该错误（注释 best-effort）。
- 数据库不可用：丢记录，会话照常；恢复后自动续写。`/healthz` 暴露 `transcript{written,dropped}` 计数。

## 7. 权限分层（读侧）

### 7.1 主体与可见层

| 层 | 主体 | 可读范围（元数据谓词） | 授予来源 | 默认 |
|---|---|---|---|---|
| M0 self | 机器 M | `from=M ∨ to=M`（含自身 `session`/`hello` 行） | 机器令牌 | 开 |
| M1 peer | 机器 M | M0 ∧ `kind='frame'` ∧ `msg_type∈call.*/mesh.*` ∧ 两端 ⊆ {M,B} | `PeerRule` `M→B`（任一 tool） | 随 ACL |
| M2 task | 机器 M | 自身 `Assigned`/`Lease.Holder` 任务的**全部**行；或直接子任务（`ParentID` 的父任务 `Assigned=M`，depth≤1） | 租约 / `mesh_delegate` | 开 |
| M3 machine | 机器 M | `from=B ∨ to=B`（B 的全量记录） | `transcript_read_grants`（admin 授予，TTL≤24h） | 关（P2） |
| U0 user | 用户 U | `user_id=U`（含其全部任务、子任务与跨机 call） | 本人 | P2 接口 |
| A0 admin | admin | 全量 | admin token | — |

- 写侧：唯一写入者是 broker 捕获点，没有对外写接口（无 `mesh_log_write`/MCP 工具）；admin 也无 UPDATE/DELETE，只能等分区到期 DROP。
- relay 落库写**逻辑端点**：A↔B 的 `call.*`/`mesh.*` 帧双方本来就都在 M0 内；M1 只是把 `machine=B` 过滤收窄到 `{M,B}`，**不扩权**；真正的跨机扩权只有 M2、M3。
- M1 方向性：只认 `allow(M→B)`；`allow(B→M)` 不授予 M 读 B 的任务/会话。即使 M 同时被允许调用 B 与 C，也读不到 B↔C。
- 授权列全部由 broker 依已认证会话生成（`from/to/task/user/session/kind/msg_type`；`to` 仅取经 `AuthorizeCall` 校验的 payload 字段），**绝不解析 `text_body`**；agent 不能靠 payload 伪造端点或扩大范围。
- 机器 owner 不因归属获得他人任务正文（shared 机器防止窥探）；owner 的机器级视图仅 `session`/`git.op` 元数据（P2 细化）。
- `viewer` 与不可建任务一致：无 log 查询权。

### 7.2 解析与执行

- `ResolveTranscriptScope(sub, q)` 是唯一入口：`sub` 由 broker 用 `Dir.Machine`/`Dir.PeerRules` + `Tasks.Get`（M2 校验父任务）组装；越权参数直接 `CodeDenied`，**不返回空集**，避免探测。
- 机器 `machine=B`：`B==M`→self；`allow(M→B)`→peer；有未过期 grant→machine；否则 deny。机器 `task=X`：`X` 的 `Assigned`/`Lease.Holder` 是 M，或 `X.ParentID` 的父任务属于 M（M2，depth≤1）才放行，返回 X 的全部行。
- SQL 先按 scope 列过滤再 `LIMIT`，禁止先取回后过滤；`fakes` 用同一个 `scope.Allows` 校验，防真实库与测试口径漂移。
- 失败关闭：Directory/TaskService 读取失败 → `CodeUnavailable`；机器撤销 → `CodeDenied`；每次查询实时解析 ACL（≤50 条规则），不缓存，撤权立即生效。
- 限流：机器 20 行 / 60KiB / 10 次每分钟（突发 3）；admin 500 行；游标 `(at,id)`；超限 `CodeQuotaExceeded`；P1 不提供 COUNT/聚合接口，防推断。
- 审计：每次查询写 `audit_events`（新增 `AuditLogQuery`：allowed/code、主体、view、目标、条件、行数），不写正文；拒绝同时记 `AuditAuthDenied`。

### 7.3 接口与授权数据

- 机器：新增 WS `transcript.query` → `transcript.rows`（机器令牌鉴权，无租约要求；仅守护进程可发；单帧 ≤60KiB，按 `(at,id)` 游标续取）。
- agent：只新增 `mesh_log_search`（`Tier0ReadOnly`，固定绑定当前 task，只回元数据 + `Snippet`，不含 `Record.Text`，≤10 条/30KiB，不接受 machine/session 参数）；原始行读取不暴露给 agent。
- 管理员：`GET /v1/admin/transcripts?task=&machine=&type=&since=&until=&limit=`（scope=all）+ `meshctl logs` 文本渲染（`--search` 走 §8）。
- 用户：P2 `Telegram /logs`（scope=user），复用同一解析器。
- P2 授权表（M3）：`transcript_read_grants(grantee, target, granted_by, expires_at)`，归 `cloud/identity`（ACL 不落日志包），`Directory` 增只读方法；admin API 发放，过期/撤销/机器吊销即失效；只授读，不授写。

### 7.4 不变量与测试

- 不变量：每条返回记录必须被 scope 覆盖；`Query`/`Search` 空 scope → `CodeDenied`；M1 永不返回 `B↔C`；M2 只覆盖自身任务与直接子任务；M3 每次访问留审计；正文一律是脱敏副本。
- `contracttest.RunTranscript` 增加 3 机（A/B/C）矩阵：A 的 self/peer 看不到 B↔C；无 ACL 时 `machine=B` 拒绝；M2 子任务可见、非子任务拒绝；`viewer` 拒绝；撤销后立即拒绝。
- 纯函数表驱动测试放 `contracts`（同 `policy_test.go`）；broker 集成测审计、限流、fail-closed。

## 8. 全文检索（双索引 + RRF）

借鉴 `fts.ts`（SQLite FTS5：Porter + trigram、RRF 合并、完整命中优先、拼写纠正兜底、只回片段），映射到 Postgres，保持零 LLM。

### 8.1 两套索引

- Porter → `to_tsvector('english', text_body)` 生成列 `tsv` + GIN：英文词干（`run`/`running`）。
- trigram → `text_body gin_trgm_ops`：路径、文件名、代码标识符（如 `register_test`、`cmd/meshd/register/register_test.go`）与中文子串。
- 两套都只建在 `kind='frame'` 上；`session`/`git.op` 元数据不参与检索。

### 8.2 查询、融合与片段

- 先用 §7 scope 谓词过滤，**授权先于打分**；再按 `task/project（join tasks）/machine/session/since` 缩圈，禁止先检索后过滤。
- 两路各取 `3×k` 候选并按名次编号，RRF `k=60`：`score = 1/(60+r_tsv) + 1/(60+r_trgm)`；大小写不敏感的完整子串命中单独置顶（`position(lower($1) in lower(text_body))>0`），不参与 RRF 稀释。
- 拼写纠正兜底：Porter 与常规 trigram 均零命中且 query ≥3 字符时，重试一次低阈值 trigram（`pg_trgm.similarity_threshold=0.2`，`text_body % $1` 按 `similarity` 排序）；仍空则返回空集，不做无界编辑距离扫描。
- 常规 trigram 路使用默认阈值 0.3（`SET LOCAL`），避免宽召回挤掉 porter 名次。
- `k` 默认 10、上限 50；片段 ≤512B；机器侧一次响应 ≤30KiB。检索限流：机器 10 次/分、admin 30 次/分。Porter 命中用 `ts_headline`；仅 trigram 命中在 Go 里取首个命中位置 ±120 字符（UTF-8 边界），再做 512B 截断。

```sql
WITH p AS (
  SELECT id, row_number() OVER (ORDER BY ts_rank_cd(tsv, q) DESC, at DESC) AS r
  FROM transcripts, plainto_tsquery('english', $1) q
  WHERE kind='frame' AND tsv @@ q AND <scope> LIMIT $3
), t AS (
  SELECT id, row_number() OVER (ORDER BY similarity(text_body, $1) DESC) AS r
  FROM transcripts
  WHERE kind='frame' AND text_body % $1 AND <scope> LIMIT $3
)
SELECT id, 1.0/(60+p.r) + 1.0/(60+t.r) AS score
FROM p FULL JOIN t ON p.id=t.id ORDER BY score DESC LIMIT $2;
```

### 8.3 与 Memory Brief 的边界

- Brief 仍是 claim 时一次注入的策划层；log 检索只做「证据核对」（如确认某路径来自哪次调用），不回写 Memory、不做摘要、不判断该保留什么。
- agent 入口只有 `mesh_log_search`（Tier0，绑定当前 task，见 §7 M2）；跨机与全量检索只给 admin，避免 agent 把日志当外泄通道。
- 命中带 `trn_` ID 与时间，可回原记录（admin 展开全文）；结果不自动注入下一轮 prompt。

### 8.4 索引预算

- 20MB/天文本 → tsv GIN 约 +20–30%，trgm GIN 约 +2–3×，7 天合计 <0.5GB；只索引 `kind='frame'`。
- 超预算时只给最近 3 个分区建索引，冷分区保留原文、仅按元数据查询，索引先 DROP 再谈扩容。

## 9. 2C2G 预算

- 心跳逐帧会到 ~57MB/天（50 设备 × 15s × 双帧），故排除；聚合后按 2 万条/天 × ~1KB ≈ 20MB/天，7 天 ≈ 140MB、8 个分区。
- 单条 ≤8KiB、批量写、与业务共用 ≤25 连接池；查询按主体限行（admin 500 / 机器 20，§7），禁止全表扫。
- 保留期 `DefaultTranscriptRetentionDays = 7`，`-transcript-retain-days` 可调，硬上限由分区 DROP 保证。

## 10. 装配、Fake 与验收

- `cloud/transcript/{transcript,postgres,transcript_test}.go`，与 `cloud/memory` 同构：`NewPostgres(pool, clock)` + `NewInMemory(clock)`（内存 ring，供 P0/测试）。
- `broker.Deps.Transcript c.Transcript`（nil=关闭）；`cmd/meshd/app.go` 有 DSN 用 Postgres，否则 fake；`-transcript=false` 为 kill switch。
- `contracttest.RunTranscript`：追加→scope 矩阵（self/peer/task/machine/user/all）、越权拒绝、稳定排序、单条超长截断、空 scope 拒绝、接口无私改方法。
- 检索套件：RRF 两路名次融合、完整子串置顶、词干命中（run/running）、trigram 路径命中、拼写兜底、片段 ≤512B、scope 内零越权。
- broker 单测：脱敏、心跳不逐帧入库、relay 端点重写、队列满不阻塞读循环、撤销即拒、限流、`AuditLogQuery`、`mesh_log_search` 固定 task。
- `contracts/mcp.go` 增 `ToolLogSearch`（Tier0，`{query,since?,limit?}`），broker 实现 `execLogSearch`，daemon 透传；`LocalTools` 不变。
- 兼容性：线协议只新增 `transcript.query`/`transcript.rows`，旧 daemon 不发送即无影响；`ToolTiers`/`ToolSpecs` 增 `mesh_log_search`；`AuditKind` 增 `log.query`，`cmd/meshd/audit_pg.go` 与 `fakes.Audit` 同步。
- 迁移：`0003_transcript.sql` 建生成列 `tsv` + 两套 GIN（`kind='frame'` 部分索引）；`pg_trgm` 复用 `0001` 已建扩展。
- Fake 与 Postgres 行为必须一致：超长截断而非拒绝（与 memory fake 的现状差异不同）。

## 11. 不做（P1 边界）

- 不做向量检索、LLM 重排或生成式摘要：检索只回片段，判断仍由调用方做。
- 不做哈希链防篡改（append-only 授权 + 每行 sha256 已够 P1）；不做端到端加密（云端本就是信任边界）。
- M3 显式读授权与用户 `/logs` 延后 P2；P1 上线 M0/M1/M2 + admin，读权限默认最小。
- 不做跨分区全局拼写词典；兜底只走 `pg_trgm` 相似度。
