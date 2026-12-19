# 机器端连接监测
- `meshagent -gui` 附加本机页面 `http://127.0.0.1:18761/`，`-gui-port 0` 随机分配并打印地址。
- `-monitor-only` 仅握手、心跳与撤销处理，不启动 MCP，不接任务；默认仍按正常机器端运行。
- `-gui-dir cmd/meshagent/internal/dashboard` 每次请求从指定目录加载，修改后刷新即可，缺失文件回退内嵌版本。
- `index.html` 布局，`style.css` 配色和响应式样式，`app.js` 渲染与最近 30 条页面记录。
- `GET /api/status` 返回 name、host（连接端点）、monitorOnly、state、lastReply（Unix 毫秒，0 表示无回执）、heartbeatSeconds。
- `state` 支持 connecting、online、stale、reconnecting；页面读取失败单独标记 unavailable。
