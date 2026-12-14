# RFC 0001 — Telegram Chat 卡片

- 范围：`contracts/`、scheduler、daemon、imgw、迁移。
- `/chat` 提交可选 `reply_format=telegram_card_v1`，任务记录持久化；空值保留原行为。
- `TaskResult.telegram_card` 可选，保存标题、KV、清单、详情；`summary` 用于纯文本展示。
- 机器端 Skill 生成受限 JSON，云端 Go 渲染 Telegram entities；折叠详情使用原生交互。
- 卡片限 4096 JSON 字节，每类最多 12 项；无效卡片降级至摘要。
- 向后兼容：数据库列缺省为空，旧客户端忽略新增 JSON 字段，Fake 同步。
