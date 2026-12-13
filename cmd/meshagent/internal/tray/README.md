# meshagent 托盘
- Windows 交互桌面默认开启，`-tray=false` 关闭。服务会话跳过。
- `-tray-theme PATH` 启动时读取 UTF-8 JSON，复制 `theme.json` 后按状态覆盖整项 `label` 与 `color`（#RRGGBB），无需重新编译。
- `machine/daemon/status.go` 的 `(*Daemon).ConnectionStatus()` 返回状态、最近回执时间与心跳周期，不含凭据。
- `theme.go` 管理提示文本，`tray_windows.go` 管理图标与 Windows 调用，`cmd/meshagent/main.go:runAgent` 接入替代 UI。
- PowerShell 桌面验证 `$env:MESH_TRAY_TEST="1"; go test -count=1 ./cmd/meshagent/internal/tray`。
