package tray

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"runtime"
	"time"
	"unsafe"

	"github.com/machine-mesh/mesh/machine/daemon"
	"golang.org/x/sys/windows"
	"golang.org/x/sys/windows/svc"
)

var (
	user32        = windows.NewLazySystemDLL("user32.dll")
	createWindow  = user32.NewProc("CreateWindowExW")
	destroyWindow = user32.NewProc("DestroyWindow")
	makeIcon      = user32.NewProc("CreateIcon")
	destroyIcon   = user32.NewProc("DestroyIcon")
	notify        = windows.NewLazySystemDLL("shell32.dll").NewProc("Shell_NotifyIconW")
)

// Layout of NOTIFYICONDATAW on both 32-bit and 64-bit Windows.
type notifyIconData struct {
	size                uint32
	window              uintptr
	id, flags, callback uint32
	icon                uintptr
	tip                 [128]uint16
	state, mask         uint32
	info                [256]uint16
	version             uint32
	title               [64]uint16
	infoFlags           uint32
	guid                windows.GUID
	balloon             uintptr
}

const (
	nimAdd    = 0
	nimModify = 1
	nimDelete = 2
	nifIcon   = 2
	nifTip    = 4
)

func createIcon(rgb uint32) (uintptr, error) {
	const n = 32
	var pixels [n * n]uint32
	var mask [n * n / 8]byte
	for i := range pixels {
		x, y := 2*(i%n)-31, 2*(i/n)-31
		r := x*x + y*y
		switch {
		case r > 30*30:
			mask[i/8] |= 0x80 >> (i % 8)
		case r > 27*27:
			pixels[i] = 0xffffffff
		default:
			pixels[i] = 0xff000000 | rgb
		}
	}
	icon, _, err := makeIcon.Call(0, n, n, 1, 32, uintptr(unsafe.Pointer(&mask)), uintptr(unsafe.Pointer(&pixels)))
	if icon == 0 {
		return 0, fmt.Errorf("CreateIcon: %w", err)
	}
	return icon, nil
}

func (d *notifyIconData) send(action uintptr) bool {
	ok, _, _ := notify.Call(action, uintptr(unsafe.Pointer(d)))
	return ok != 0
}

func trayWindow() (uintptr, error) {
	class := windows.StringToUTF16Ptr("STATIC")
	const hwndMessage = ^uintptr(2)
	hwnd, _, err := createWindow.Call(0, uintptr(unsafe.Pointer(class)), 0, 0, 0, 0, 0, 0, hwndMessage, 0, 0, 0)
	if hwnd == 0 {
		return 0, fmt.Errorf("tray window: %w", err)
	}
	return hwnd, nil
}

// Available reports that this build includes the native tray implementation.
func Available() bool { return true }

// RequiresMainThread reports whether the tray event loop must run on the main goroutine.
func RequiresMainThread() bool { return false }

// Run owns only the tray resources. The caller cancels and joins it on shutdown.
func Run(ctx context.Context, snapshot func() daemon.ConnectionStatus, path string) error {
	if service, err := svc.IsWindowsService(); err == nil && service {
		return nil
	}
	var config []byte
	if path != "" {
		data, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		config = data
	}
	theme, err := parseTheme(config)
	if err != nil {
		return err
	}

	// A message-only STATIC window supplies a unique owner without a visible
	// window or mouse callbacks. DestroyWindow must run on its creator thread.
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()
	hwnd, err := trayWindow()
	if err != nil {
		return err
	}
	defer destroyWindow.Call(hwnd)
	icons := make(map[daemon.ConnectionState]uintptr)
	for state, v := range theme {
		icon, err := createIcon(v.RGB)
		if err != nil {
			return err
		}
		defer destroyIcon.Call(icon)
		icons[state] = icon
	}
	data := notifyIconData{window: hwnd, id: 1, flags: nifIcon | nifTip}
	data.size = uint32(unsafe.Sizeof(data))
	defer data.send(nimDelete)
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	var previous daemon.ConnectionStatus
	var refresh time.Time
	missing := false
	for ctx.Err() == nil {
		status := snapshot()
		// Periodically re-add after Explorer restarts, even if status hasn't changed.
		if status != previous || time.Now().After(refresh) {
			data.icon = icons[status.State]
			copy(data.tip[:], windows.StringToUTF16(theme[status.State].tooltip(status.LastReply)))
			if !data.send(nimModify) && !data.send(nimAdd) {
				if !missing {
					slog.Warn("Windows notification area unavailable, retrying")
				}
				missing = true
			} else {
				missing = false
			}
			previous = status
			refresh = time.Now().Add(10 * time.Second)
		}
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
		}
	}
	return nil
}
