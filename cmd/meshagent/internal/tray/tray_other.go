//go:build !windows && !darwin

package tray

import (
	"context"
	"errors"

	"github.com/machine-mesh/mesh/machine/daemon"
)

// Run reports an explicit request on an unsupported platform.
func Run(context.Context, func() daemon.ConnectionStatus, string) error {
	return errors.New("system tray is only available on Windows or macOS")
}
