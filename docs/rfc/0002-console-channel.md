# RFC 0002：跨机交互式 Console 会话通道

- **提议 Agent**：coordinator
- **影响目录与角色**：`contracts/`（coordinator）· `cloud/broker/`（broker）· `machine/provider/`、`machine/daemon/`、`cli/`（daemon）· `cmd/meshd/`
- **动机**：现有 `console_exec` 仅支持一次性请求/响应，无长期有状态交互终端、无全双工流控背压，也缺乏 `meshctl console attach` 实时入口。
- **拟议变更**：
  - `contracts/ids.go`：新增 `PrefixConsole = "cns_"` 与 `ConsoleID`。
  - `contracts/control.go`：新增 `MaxConsoleFrameBytes = 16 KiB`、`ConsoleWindowBytes = 64 KiB`，帧类型 `console.open|opened|data|resize|ack|close|exit`。
  - `contracts/mcp.go`：在 `LocalTools` 新增 `console_open`、`console_write`、`console_read`、`console_close`（可供本机和跨机 `mesh_machine_call` 调用）。
  - `contracts/httpapi.go` & `contracts/audit.go`：新增 `GET /v1/console/attach` 全双工 WebSocket 入口与 `AuditConsoleOpen`/`AuditConsoleClose`（仅审计会话起止与字节统计，严禁落库终端输出）。
  - 限额与鉴权：每机 4 会话、全局 32 会话、空闲 10 分钟（`contracts.Clock`）清理；`attach` 限 owner 或 admin（非 owner admin 经 `ConfirmGate` 二次确认）。
- **兼容性与迁移**：纯增量扩展，无 DB 迁移；`TestDaemonMCP15ToolsAndStdio` 放宽为对比 `len(c.ToolSpecs)`。
