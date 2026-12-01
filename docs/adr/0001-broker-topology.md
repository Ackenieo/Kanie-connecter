# ADR 0001：v1 采用云端 Broker 出站长连接拓扑

- **状态**：已采纳
- **背景**：团队 50 人的电脑分布在办公网、家庭 NAT 与移动网络后，同时需要集中审计与防横向扩散。
- **决策**：v1 所有机器仅向云端 `meshd` 建立一条出站 WebSocket 连接（Broker 模式），跨机工具调用均经 `meshd` 鉴权、审计后转发；跨机暴露单一网关工具 `mesh_machine_call(machine, tool, arguments)` + `mesh_machine_list()`，避免 `N 台机器 × M 个工具` 撑爆 Agent 上下文。
- **后果**：美国服务器承担控制信令转发（100 连接约占数 MB 内存，完全在 2C2G 预算内）；大体积代码同步走受并发限制的 `/git/` 通道，不阻塞 WebSocket。
