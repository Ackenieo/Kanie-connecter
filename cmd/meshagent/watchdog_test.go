package main

import (
	"bytes"
	"context"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"
)

func TestWatchdogHelperProcess(t *testing.T) {
	if os.Getenv("MESH_WATCHDOG_HELPER") != "1" {
		return
	}
	counterPath := os.Getenv("MESH_WATCHDOG_COUNTER")
	mode := os.Getenv("MESH_WATCHDOG_MODE")
	count := 0
	if b, err := os.ReadFile(counterPath); err == nil {
		count, _ = strconv.Atoi(strings.TrimSpace(string(b)))
	}
	count++
	_ = os.WriteFile(counterPath, []byte(strconv.Itoa(count)), 0o600)

	switch mode {
	case "crash-then-stop":
		if count == 1 {
			fmt.Fprintln(os.Stderr, "simulated exit with Bearer secret-token-xyz")
			os.Exit(0) // clean exit 0 must STILL be restarted by watchdog
		}
		if count == 2 {
			fmt.Fprintln(os.Stderr, "simulated crash #2")
			os.Exit(2)
		}
		// Run #3 writes stop file so watchdog exits cleanly.
		_ = os.WriteFile(filepath.Join(filepath.Dir(counterPath), watchdogStopFileName), []byte("stop\n"), 0o600)
		time.Sleep(300 * time.Millisecond)
		os.Exit(0)
	case "hold":
		time.Sleep(10 * time.Second)
		os.Exit(0)
	}
	os.Exit(0)
}

func TestRunWatchdogRestartsExitZeroAndCrash(t *testing.T) {
	dir := t.TempDir()
	counterPath := filepath.Join(dir, "count.txt")
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	var logBuf bytes.Buffer
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	env := append(os.Environ(),
		"MESH_WATCHDOG_HELPER=1",
		"MESH_WATCHDOG_COUNTER="+counterPath,
		"MESH_WATCHDOG_MODE=crash-then-stop",
	)
	err = runWatchdog(ctx, watchdogOptions{
		BinaryPath:   exe,
		ChildArgs:    []string{"-test.run=TestWatchdogHelperProcess"},
		ChildEnv:     env,
		WorkDir:      dir,
		MinBackoff:   50 * time.Millisecond,
		MaxBackoff:   150 * time.Millisecond,
		StableUptime: time.Minute,
		PollInterval: 30 * time.Millisecond,
		Logger:       log.New(&logBuf, "", 0),
	})
	if err != nil {
		t.Fatalf("runWatchdog: %v", err)
	}
	raw, err := os.ReadFile(counterPath)
	if err != nil {
		t.Fatalf("read counter: %v", err)
	}
	if got := strings.TrimSpace(string(raw)); got != "3" {
		t.Fatalf("expected 3 child launches, got %q; logs:\n%s", got, logBuf.String())
	}
	logs := logBuf.String()
	if strings.Contains(logs, "secret-token-xyz") || !strings.Contains(logs, "[redacted]") {
		t.Fatalf("expected stderr secret redacted in watchdog logs, got:\n%s", logs)
	}
	if !strings.Contains(logs, "restarting in") || !strings.Contains(logs, "stopped child cleanly") {
		t.Fatalf("expected restart and clean stop logs, got:\n%s", logs)
	}
}

func TestRunWatchdogSingleInstanceLock(t *testing.T) {
	dir := t.TempDir()
	release, already, err := acquireWatchdogLock(dir)
	if err != nil || already {
		t.Fatalf("first acquireWatchdogLock failed: already=%v err=%v", already, err)
	}
	defer release()

	_, already2, err2 := acquireWatchdogLock(dir)
	if err2 != nil || !already2 {
		t.Fatalf("second acquireWatchdogLock should report alreadyRunning=true, got already=%v err=%v", already2, err2)
	}

	// Verify runWatchdog exits cleanly without spawning when locked.
	var logBuf bytes.Buffer
	err = runWatchdog(context.Background(), watchdogOptions{
		BinaryPath: "nonexistent-binary-should-not-run",
		WorkDir:    dir,
		Logger:     log.New(&logBuf, "", 0),
	})
	if err != nil || !strings.Contains(logBuf.String(), "already running") {
		t.Fatalf("expected graceful skip when locked, err=%v logs=%s", err, logBuf.String())
	}
}

func TestTailBufferBoundsAndRedacts(t *testing.T) {
	tb := newTailBuffer(64)
	_, _ = tb.Write([]byte(strings.Repeat("a", 80) + " token=mysecret\nline2"))
	got := tb.String()
	if strings.Contains(got, "mysecret") || !strings.Contains(got, "[redacted]") || strings.Contains(got, "\n") {
		t.Fatalf("unexpected sanitized tailBuffer output: %q", got)
	}
	if len(got) > 64 {
		t.Fatalf("expected tail bounded to 64 bytes, got %d (%q)", len(got), got)
	}
}
