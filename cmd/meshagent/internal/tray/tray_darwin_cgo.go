//go:build darwin && cgo

package tray

import (
	"bytes"
	"context"
	"image"
	"image/color"
	"image/png"
	"os"
	"time"

	"fyne.io/systray"

	"github.com/Ackenieo/ssrconnecter/machine/daemon"
)

// Run shows the cloud connection state as a macOS menu bar status item.
// Colors, tooltip and refresh cadence mirror the Windows notification-area
// tray. It blocks until ctx is cancelled, then removes the item and returns.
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

// stateIconPNG draws a 32x32 status dot: a white ring around the state color,
// matching the geometry of the generated Windows tray icon.
func stateIconPNG(rgb uint32) []byte {
	const n = 32
	img := image.NewRGBA(image.Rect(0, 0, n, n))
	fill := color.RGBA{R: byte(rgb >> 16), G: byte(rgb >> 8), B: byte(rgb), A: 255}
	ring := color.RGBA{R: 255, G: 255, B: 255, A: 255}
	clear := color.RGBA{A: 0}

	for y := 0; y < n; y++ {
		for x := 0; x < n; x++ {
			dx := 2*x - (n - 1)
			dy := 2*y - (n - 1)
			d2 := dx*dx + dy*dy
			switch {
			case d2 > 30*30:
				img.SetRGBA(x, y, clear)
			case d2 > 27*27:
				img.SetRGBA(x, y, ring)
			default:
				img.SetRGBA(x, y, fill)
			}
		}
	}

	var buf bytes.Buffer
	if err := png.Encode(&buf, img); err != nil {
		return nil
	}
	return buf.Bytes()
}
