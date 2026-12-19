# meshagent 托盘
- Windows 交互桌面默认开启，`-tray=false` 关闭；服务会话跳过。
- macOS 菜单栏托盘需以 `CGO_ENABLED=1` + Xcode 构建（`fyne.io/systray`/Cocoa），默认开启；`CGO_ENABLED=0` 交叉构建为明确桩并自动关闭 `-tray` 默认值。
- macOS 托盘事件循环必须运行在主 goroutine，`cmd/meshagent/main.go` 将 daemon 置于后台、托盘留在主 goroutine；Windows 路径不变。
- `-tray-theme PATH` 启动时读取 UTF-8 JSON，复制 `theme.json` 后按状态覆盖整项 `label` 与 `color`（#RRGGBB），无需重新编译。
- `machine/daemon/status.go` 的 `(*Daemon).ConnectionStatus()` 返回状态、最近回执时间与心跳周期，不含凭据。
- `theme.go` 管理提示文本，`tray_windows.go` 与 `tray_darwin_cgo.go` 分别管理 Windows/macOS 图标与系统调用，`icon.go` 提供 macOS PNG 图标，`cmd/meshagent/main.go` 接入替代 UI。
- PowerShell 桌面验证 `$env:MESH_TRAY_TEST="1"; go test -count=1 ./cmd/meshagent/internal/tray`。
