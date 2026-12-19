//go:build darwin && !cgo

package tray

import (
	"context"
	"errors"

	"github.com/machine-mesh/mesh/machine/daemon"
)

// Available reports that this build has no native tray implementation. The
// native menu bar item needs Cocoa via cgo; building on a Mac with Xcode
// (CGO_ENABLED=1) selects the real implementation in tray_darwin_cgo.go.
func Available() bool { return false }

// RequiresMainThread reports whether the tray event loop must run on the main goroutine.
func RequiresMainThread() bool { return false }

// Run is the stub used by CGO_ENABLED=0 / cross-compiled macOS builds.
func Run(context.Context, func() daemon.ConnectionStatus, string) error {
	return errors.New("macOS system tray requires a cgo/Xcode build (CGO_ENABLED=1)")
}
