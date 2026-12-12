# RFC 0001：本机交互会话（Local Session）

- **提议 Agent**：coordinator
- **影响目录与角色**：`contracts/`（coordinator）· `cloud/broker/`（broker）· `machine/daemon/`、`cmd/meshagent/`、`cli/`（daemon）
- **动机**：
  - 跨机调用身份只有「task 租约持有者」：`CallRequest`/`MeshRequest` 必带 `Task+Epoch`，broker 用 `task.CreatedBy` 作 `OnBehalfOf`。
  - 本机手动开的 agent / IDE 无 task → `mesh_machine_call` 不可用；IDE 只能嵌 admin token 走 HTTP，越权。
- **拟议变更**：
  - `contracts.CallOrigin`：`OriginTask`（默认，空串等价）| `OriginLocal`。
  - `CallRequest`/`MeshRequest`/`CallInvoke` 增 `Origin`；`OriginLocal` 时 `Task`/`Epoch` 必为空。
  - broker：`OriginLocal` 跳过租约校验，`OnBehalfOf = caller.Owner`；owner 禁用→`CodeDenied`；审计 `Task=""`。
  - local 可用 mesh 工具：`mesh_machine_list`、`mesh_delegate`（`CreatedBy=caller.Owner`，无 Parent）、`mesh_task_status`、`mesh_machine_call`；其余（milestone/promote/memory_write）→`CodeInvalidArgument`。
  - `AuthorizeCall`：同 owner 机器互通免 peer 规则；跨 owner 仍需 `PeerRule`；`Hop>0`、revoked、`CanDispatch` 不变。
  - daemon：`POST /mcp/local`（仅 127.0.0.1）+ `<workdir>/local.secret`（`0600`，每次启动轮换）+ `<workdir>/local.endpoint`；`meshagent mcp-stdio -local -workdir <dir>`。
- **兼容性与迁移**：旧帧无 `Origin` 视为 `task`，行为不变；`contracts/policy_test.go` 补同 owner 用例；`cloud/broker` 表驱动补 local 用例。
