# ADR 0003：`outcome_unknown` 错误码与 Fencing Epoch 租约

- **状态**：已采纳
- **背景**：机器上的工具调用（特别是无沙箱 `console_exec`）具有副作用。当请求已发往目标机器但在超时前掉线，云端无法得知命令是否已执行。
- **决策**：
  1. 严格区分**未投递**（`machine_offline`, `unavailable`，允许重试）与**已投递但结果未知**（`outcome_unknown`，`Retryable() == false`，绝不自动重放）。
  2. 任务租约携带单调递增的 `Epoch`（Fencing Token）。`leased`（尚未开始执行）超时可安全回退为 `queued` 并将 `Epoch+1`；`running` / `delegated` / `awaiting_confirm` 超时一律转入终态 `outcome_unknown`，旧机器恢复联网后的上报因 `Epoch` 过期被 `lease_lost` 拦截。
