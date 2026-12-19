//go:build !windows && !darwin

package tray

import (
	"context"
	"errors"

	"github.com/machine-mesh/mesh/machine/daemon"
)

// Available reports that this build has no native tray implementation.
func Available() bool { return false }

// RequiresMainThread reports whether the tray event loop must run on the main goroutine.
func RequiresMainThread() bool { return false }

// Run reports an explicit request on an unsupported platform.
func Run(context.Context, func() daemon.ConnectionStatus, string) error {
	return errors.New("system tray is only available on Windows or macOS")
}
