# ADR 0002：类 Scion 工作区契约与 v1 Git 后端

- **状态**：已采纳
- **背景**：系统采用无沙箱模式，依赖高密度不可变快照与跨机稀疏工作区交接；但开源 Scion 复刻尚在演进，且云端仅有 2 核 2G。
- **决策**：
  1. 在 `contracts.Workspace` 定义与具体 VCS 解耦的契约（`Open`, `Snapshot`, `Restore`, `Diff`, `Get`, `Tag`, `ResolveTag`, `Close`）与内容寻址 `ChangesetID`。
  2. v1 使用裸 Git 仓库 + 部分克隆（`--filter=blob:none`）+ `sparse-checkout` 实现（Windows 上不做 ProjFS 虚拟挂载以降低复杂度）。
  3. Diff / Merge 计算下放到机器端执行，云端仅做只追加 Hook 校验与最多 3 并发传输限流，保护 2C2G 服务器；待 P5 迁移原生 Scion 时只替换 `cloud/vcs` 与 `machine/wsclient`。
