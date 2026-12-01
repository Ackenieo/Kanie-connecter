//go:build !windows

package provider

import (
	"context"
	"errors"
	"os/exec"
	"sync"
	"syscall"
)

type processTree struct {
	pgid int
	once sync.Once
}

func buildShellCommand(cmdline string) *exec.Cmd {
	return exec.Command("sh", "-c", cmdline)
}

func prepareCommand(cmd *exec.Cmd) {
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
}

func attachProcessTree(cmd *exec.Cmd) (*processTree, error) {
	if cmd.Process == nil {
		return &processTree{}, nil
	}
	return &processTree{pgid: cmd.Process.Pid}, nil
}

func (t *processTree) Terminate(_ context.Context) error {
	if t == nil || t.pgid <= 0 {
		return nil
	}
	if err := syscall.Kill(-t.pgid, syscall.SIGKILL); err != nil && !errors.Is(err, syscall.ESRCH) {
		return err
	}
	return nil
}

func (t *processTree) Close() {
	if t == nil {
		return
	}
	t.once.Do(func() { t.pgid = 0 })
}

func isProcessAlive(pid int) bool {
	if pid <= 0 {
		return false
	}
	err := syscall.Kill(pid, 0)
	return err == nil
}
