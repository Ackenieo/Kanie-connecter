//go:build darwin && cgo

package tray

import (
	"context"
	"os"
	"time"

	"fyne.io/systray"

	"github.com/machine-mesh/mesh/machine/daemon"
)

// Available reports that this build includes the native macOS menu bar tray.
func Available() bool { return true }

// RequiresMainThread reports that Cocoa's event loop must run on the main
// goroutine; main.go dispatches accordingly.
func RequiresMainThread() bool { return true }

// Run shows the cloud connection state as a macOS menu bar status item.
// Colors, tooltip and refresh cadence mirror the Windows notification-area
// tray. It blocks until ctx is cancelled, then removes the item and returns.
// It must be called from the main goroutine.
func Run(ctx context.Context, snapshot func() daemon.ConnectionStatus, themePath string) error {
	var config []byte
	if themePath != "" {
		data, err := os.ReadFile(themePath)
		if err != nil {
			return err
		}
		config = data
	}
	theme, err := parseTheme(config)
	if err != nil {
		return err
	}

	icons := make(map[daemon.ConnectionState][]byte, len(theme))
	for state, st := range theme {
		icons[state] = stateIconPNG(st.RGB)
	}

	systray.Run(func() {
		img := icons[daemon.Connecting]
		if img == nil {
			img = icons[daemon.Online]
		}
		systray.SetIcon(img)
		systray.SetTooltip("Machine Mesh")

		go func() {
			ticker := time.NewTicker(time.Second)
			defer ticker.Stop()
			var previous daemon.ConnectionStatus
			var refresh time.Time
			for {
				select {
				case <-ctx.Done():
					systray.Quit()
					return
				case <-ticker.C:
				}

				status := snapshot()
				if status == previous && time.Now().Before(refresh) {
					continue
				}
				st, ok := theme[status.State]
				if !ok {
					st = theme[daemon.Connecting]
				}
				if img := icons[status.State]; img != nil {
					systray.SetIcon(img)
				}
				systray.SetTooltip(st.tooltip(status.LastReply))
				previous = status
				refresh = time.Now().Add(10 * time.Second)
			}
		}()
	}, func() {})

	return nil
}
