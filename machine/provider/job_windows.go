//go:build windows

package provider

import (
	"context"
	"errors"
	"fmt"
	"os/exec"
	"sync"
	"syscall"
	"time"
	"unsafe"

	"golang.org/x/sys/windows"
)

const jobObjectBasicAccountingInfoClass = 1

type jobBasicAccountingInfo struct {
	TotalUserTime             int64
	TotalKernelTime           int64
	ThisPeriodTotalUserTime   int64
	ThisPeriodTotalKernelTime int64
	TotalPageFaultCount       uint32
	TotalProcesses            uint32
	ActiveProcesses           uint32
	TotalTerminatedProcesses  uint32
}

type processTree struct {
	mu   sync.Mutex
	job  windows.Handle
	once sync.Once
}

func buildShellCommand(cmdline string) *exec.Cmd {
	cmd := exec.Command("cmd")
	cmd.SysProcAttr = &syscall.SysProcAttr{
		// Pass verbatim /C command line so inner quotes are not backslash-escaped by Go's argv builder.
		CmdLine:       `cmd.exe /C ` + cmdline,
		CreationFlags: windows.CREATE_NEW_PROCESS_GROUP,
	}
	return cmd
}

func prepareCommand(cmd *exec.Cmd) {
	if cmd.SysProcAttr == nil {
		cmd.SysProcAttr = &syscall.SysProcAttr{}
	}
	cmd.SysProcAttr.CreationFlags |= windows.CREATE_NEW_PROCESS_GROUP
}

func attachProcessTree(cmd *exec.Cmd) (*processTree, error) {
	if cmd.Process == nil {
		return nil, fmt.Errorf("process not started")
	}
	job, err := windows.CreateJobObject(nil, nil)
	if err != nil {
		return nil, fmt.Errorf("create job object: %w", err)
	}
	var info windows.JOBOBJECT_EXTENDED_LIMIT_INFORMATION
	info.BasicLimitInformation.LimitFlags = windows.JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE
	if _, err := windows.SetInformationJobObject(
		job,
		windows.JobObjectExtendedLimitInformation,
		uintptr(unsafe.Pointer(&info)),
		uint32(unsafe.Sizeof(info)),
	); err != nil {
		_ = windows.CloseHandle(job)
		return nil, fmt.Errorf("set job limit: %w", err)
	}

	proc, err := windows.OpenProcess(
		windows.PROCESS_SET_QUOTA|windows.PROCESS_TERMINATE|windows.SYNCHRONIZE,
		false,
		uint32(cmd.Process.Pid),
	)
	if err != nil {
		_ = windows.CloseHandle(job)
		if errors.Is(err, windows.ERROR_INVALID_PARAMETER) || cmd.ProcessState != nil {
			return &processTree{}, nil
		}
		return nil, fmt.Errorf("open process %d for job assignment: %w", cmd.Process.Pid, err)
	}
	defer func() { _ = windows.CloseHandle(proc) }()

	if err := windows.AssignProcessToJobObject(job, proc); err != nil {
		// If the process already exited before assignment, treat as no-op.
		if errors.Is(err, windows.ERROR_ACCESS_DENIED) {
			if st, waitErr := windows.WaitForSingleObject(proc, 0); waitErr == nil && st == windows.WAIT_OBJECT_0 {
				_ = windows.CloseHandle(job)
				return &processTree{}, nil
			}
		}
		_ = windows.CloseHandle(job)
		return nil, fmt.Errorf("assign process to job: %w", err)
	}
	return &processTree{job: job}, nil
}

func (t *processTree) Terminate(ctx context.Context) error {
	if t == nil {
		return nil
	}
	t.mu.Lock()
	job := t.job
	if job == 0 {
		t.mu.Unlock()
		return nil
	}
	err := windows.TerminateJobObject(job, 1)
	t.mu.Unlock()
	if err != nil && !errors.Is(err, windows.ERROR_INVALID_HANDLE) {
		return fmt.Errorf("terminate job object: %w", err)
	}
	// Confirm every descendant process in the job has exited before returning.
	var acct jobBasicAccountingInfo
	for {
		t.mu.Lock()
		job = t.job
		if job == 0 {
			t.mu.Unlock()
			return nil
		}
		qErr := windows.QueryInformationJobObject(
			job,
			jobObjectBasicAccountingInfoClass,
			uintptr(unsafe.Pointer(&acct)),
			uint32(unsafe.Sizeof(acct)),
			nil,
		)
		t.mu.Unlock()
		if qErr != nil || acct.ActiveProcesses == 0 {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(5 * time.Millisecond):
		}
	}
}

func (t *processTree) Close() {
	if t == nil {
		return
	}
	t.once.Do(func() {
		t.mu.Lock()
		job := t.job
		t.job = 0
		if job != 0 {
			_ = windows.CloseHandle(job)
		}
		t.mu.Unlock()
	})
}

func isProcessAlive(pid int) bool {
	if pid <= 0 {
		return false
	}
	h, err := windows.OpenProcess(windows.PROCESS_QUERY_LIMITED_INFORMATION|windows.SYNCHRONIZE, false, uint32(pid))
	if err != nil {
		return false
	}
	defer func() { _ = windows.CloseHandle(h) }()
	var code uint32
	if err := windows.GetExitCodeProcess(h, &code); err != nil {
		return false
	}
	const stillActive = 259
	return code == stillActive
}
