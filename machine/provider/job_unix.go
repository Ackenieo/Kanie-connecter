//go:build !windows

package provider

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"sync/atomic"
	"syscall"
	"time"
)

type processTree struct {
	pgid atomic.Int64
}

func buildShellCommand(cmdline string) *exec.Cmd {
	return exec.Command("sh", "-c", cmdline)
}

func prepareCommand(cmd *exec.Cmd) {
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
}

func attachProcessTree(cmd *exec.Cmd) (*processTree, error) {
	t := &processTree{}
	if cmd.Process != nil {
		t.pgid.Store(int64(cmd.Process.Pid))
	}
	return t, nil
}

func (t *processTree) Terminate(ctx context.Context) error {
	if t == nil {
		return nil
	}
	pgid := int(t.pgid.Load())
	if pgid <= 0 {
		return nil
	}
	if err := syscall.Kill(-pgid, syscall.SIGKILL); err != nil && !errors.Is(err, syscall.ESRCH) {
		return err
	}

	deadline := time.Now().Add(2 * time.Second)
	ticker := time.NewTicker(5 * time.Millisecond)
	defer ticker.Stop()

	for isProcessGroupAlive(pgid) {
		if time.Now().After(deadline) {
			break
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
			_ = syscall.Kill(-pgid, syscall.SIGKILL)
		}
	}
	return nil
}

func (t *processTree) Close() {
	if t == nil {
		return
	}
	t.pgid.Store(0)
}

func isProcessAlive(pid int) bool {
	if pid <= 0 {
		return false
	}
	if err := syscall.Kill(pid, 0); err != nil {
		return false
	}
	state, _, ok := readProcStat(pid)
	if ok && (state == 'Z' || state == 'X' || state == 'x') {
		return false
	}
	return true
}

func isProcessGroupAlive(pgid int) bool {
	if pgid <= 0 {
		return false
	}
	if err := syscall.Kill(-pgid, 0); errors.Is(err, syscall.ESRCH) {
		return false
	}
	entries, err := os.ReadDir("/proc")
	if err != nil {
		// Non-Linux Unix fallback: relies on kernel ESRCH above.
		return true
	}
	for _, ent := range entries {
		if !ent.IsDir() {
			continue
		}
		pid, err := strconv.Atoi(ent.Name())
		if err != nil || pid <= 0 {
			continue
		}
		state, pgrp, ok := readProcStat(pid)
		if !ok || pgrp != pgid {
			continue
		}
		if state != 'Z' && state != 'X' && state != 'x' {
			return true
		}
	}
	return false
}

func readProcStat(pid int) (state byte, pgrp int, ok bool) {
	b, err := os.ReadFile(fmt.Sprintf("/proc/%d/stat", pid))
	if err != nil {
		return 0, 0, false
	}
	s := string(b)
	idx := strings.LastIndexByte(s, ')')
	if idx < 0 || idx+2 >= len(s) {
		return 0, 0, false
	}
	rest := strings.Fields(s[idx+1:])
	// /proc/<pid>/stat after "(comm)": [0]=state [1]=ppid [2]=pgrp
	if len(rest) < 3 || len(rest[0]) == 0 {
		return 0, 0, false
	}
	pg, err := strconv.Atoi(rest[2])
	if err != nil {
		return 0, 0, false
	}
	return rest[0][0], pg, true
}
