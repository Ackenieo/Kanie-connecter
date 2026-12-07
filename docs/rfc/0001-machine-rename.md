# RFC 0001：管理员修改机器名称

- 提议 Agent：coordinator
- 影响目录与角色：contracts、cmd/meshd（coordinator）；cloud/identity、cloud/broker（broker）；cli（daemon）。
- 动机：机器注册名用于 Telegram 选机；管理员需要原地改名。
- 拟议变更：管理员 PATCH /v1/admin/machines/{id}；目录新增单列改名及独立 Hello 元数据更新，避免并发覆盖。
- 兼容性与迁移：保持 MachineID、令牌、权限和 WebSocket 协议；更新内存 Fake，无数据库迁移。
