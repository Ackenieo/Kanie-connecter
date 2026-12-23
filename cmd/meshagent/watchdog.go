package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"

	c "github.com/machine-mesh/mesh/contracts"
)

const (
	watchdogStopFileName    = "watchdog.stop"
	watchdogPIDFileName     = "watchdog.pid"
	daemonPIDFileName       = "agent.pid"
	defaultWatchdogMinDelay = 2 * time.Second
	defaultWatchdogMaxDelay = 30 * time.Second
	defaultWatchdogStable   = 60 * time.Second
	defaultStopPollInterval = 500 * time.Millisecond
	maxWatchdogStderrBytes  = 4096
	maxWatchdogStderrLog    = 300
)

var watchdogSecretPatterns = []*regexp.Regexp{
	regexp.MustCompile(`(?i)(bearer\s+)\S+`),
	regexp.MustCompile(`(?i)((?:token|secret|key|password)=)[^\s&;]+`),
}

type watchdogOptions struct {
	BinaryPath   string
	ChildArgs    []string
	ChildEnv     []string
	WorkDir      string
	LogFile      string
	MinBackoff   time.Duration
	MaxBackoff   time.Duration
	StableUptime time.Duration
	PollInterval time.Duration
	Logger       *log.Logger
	SkipLock     bool
}

type tailBuffer struct {
	mu  sync.Mutex
	max int
	buf []byte
}

func newTailBuffer(maxBytes int) *tailBuffer {
	if maxBytes <= 0 {
		maxBytes = maxWatchdogStderrBytes
	}
	return &tailBuffer{max: maxBytes}
}

func (b *tailBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if len(p) >= b.max {
		b.buf = append(b.buf[:0], p[len(p)-b.max:]...)
		return len(p), nil
	}
	if len(b.buf)+len(p) > b.max {
		drop := len(b.buf) + len(p) - b.max
		b.buf = append(b.buf[:0], b.buf[drop:]...)
	}
	b.buf = append(b.buf, p...)
	return len(p), nil
}

func (b *tailBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	s := string(bytes.TrimSpace(b.buf))
	s = strings.NewReplacer("\r", " ", "\n", " ", "\t", " ").Replace(s)
	for _, re := range watchdogSecretPatterns {
		s = re.ReplaceAllString(s, "${1}[redacted]")
	}
	s = strings.TrimSpace(s)
	limit := min(b.max, maxWatchdogStderrLog)
	if len(s) > limit {
		return "..." + s[len(s)-(limit-3):]
	}
	return s
}

func watchdogLockKey(workDir string) string {
	abs, err := filepath.Abs(workDir)
	if err != nil {
		abs = workDir
	}
	norm := strings.ToLower(filepath.Clean(abs))
	sum := sha256.Sum256([]byte(norm))
	return hex.EncodeToString(sum[:8])
}

func runWatchdogCmd(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("watchdog", flag.ContinueOnError)
	configPath := fs.String("config", "", "path to persistent agent.json config file")
	workDir := fs.String("workdir", "", "override working directory")
	logFile := fs.String("log-file", "", "override rotating log file path")
	minBackoff := fs.Duration("min-backoff", defaultWatchdogMinDelay, "minimum restart backoff")
	maxBackoff := fs.Duration("max-backoff", defaultWatchdogMaxDelay, "maximum restart backoff")
	if err := fs.Parse(args); err != nil {
		return c.Errorf(c.CodeInvalidArgument, "%v", err)
	}

	cfgPath := strings.TrimSpace(*configPath)
	wd := strings.TrimSpace(*workDir)
	lfPath := strings.TrimSpace(*logFile)
	if cfgPath != "" {
		absCfg, err := filepath.Abs(cfgPath)
		if err != nil {
			return c.Errorf(c.CodeInvalidArgument, "resolve config path: %v", err)
		}
		cfgPath = absCfg
		if loaded, err := loadAgentConfig(cfgPath); err == nil {
			if wd == "" {
				wd = loaded.WorkDir
			}
			if lfPath == "" {
				lfPath = loaded.LogFile
			}
		} else if wd == "" {
			wd = filepath.Dir(cfgPath)
		}
	}
	if wd == "" {
		return c.Errorf(c.CodeInvalidArgument, "watchdog requires -config or -workdir")
	}
	absWD, err := filepath.Abs(wd)
	if err != nil {
		return c.Errorf(c.CodeInvalidArgument, "resolve workdir: %v", err)
	}
	wd = absWD
	if err := os.MkdirAll(wd, 0o700); err != nil {
		return c.Errorf(c.CodeInternal, "create workdir: %v", err)
	}
	if lfPath == "" {
		lfPath = filepath.Join(wd, "meshagent.log")
	}

	lf, err := openRotatingLog(lfPath, defaultMaxLogBytes)
	if err != nil {
		return err
	}
	defer lf.Close()
	logger := log.New(lf, "", log.LstdFlags)

	exe, err := os.Executable()
	if err != nil {
		return c.Errorf(c.CodeInternal, "resolve executable: %v", err)
	}
	var childArgs []string
	if cfgPath != "" {
		childArgs = []string{"-config", cfgPath}
	} else {
		childArgs = []string{"-workdir", wd}
	}
	if strings.TrimSpace(*logFile) != "" {
		childArgs = append(childArgs, "-log-file", lfPath)
	}

	return runWatchdog(ctx, watchdogOptions{
		BinaryPath: exe,
		ChildArgs:  childArgs,
		WorkDir:    wd,
		LogFile:    lfPath,
		MinBackoff: *minBackoff,
		MaxBackoff: *maxBackoff,
		Logger:     logger,
	})
}

func runWatchdog(ctx context.Context, opts watchdogOptions) error {
	if opts.MinBackoff <= 0 {
		opts.MinBackoff = defaultWatchdogMinDelay
	}
	if opts.MaxBackoff < opts.MinBackoff {
		opts.MaxBackoff = opts.MinBackoff
	}
	if opts.StableUptime <= 0 {
		opts.StableUptime = defaultWatchdogStable
	}
	if opts.PollInterval <= 0 {
		opts.PollInterval = defaultStopPollInterval
	}
	logger := opts.Logger
	if logger == nil {
		logger = log.Default()
	}
	if err := os.MkdirAll(opts.WorkDir, 0o700); err != nil {
		return c.Errorf(c.CodeInternal, "create workdir: %v", err)
	}

	if !opts.SkipLock {
		release, already, err := acquireWatchdogLock(opts.WorkDir)
		if err != nil {
			return c.Errorf(c.CodeInternal, "acquire watchdog lock: %v", err)
		}
		if already {
			logger.Printf("watchdog: another instance already running (workdir=%s); exiting", opts.WorkDir)
			return nil
		}
		defer release()
	}

	stopFile := filepath.Join(opts.WorkDir, watchdogStopFileName)
	wdPIDFile := filepath.Join(opts.WorkDir, watchdogPIDFileName)
	agentPIDFile := filepath.Join(opts.WorkDir, daemonPIDFileName)
	_ = os.Remove(stopFile) // clear stale stop marker from an earlier manual stop
	_ = writePIDFile(wdPIDFile, os.Getpid())
	defer func() {
		_ = os.Remove(agentPIDFile)
		_ = os.Remove(wdPIDFile)
	}()

	logger.Printf("watchdog: started (pid=%d, workdir=%s, min_backoff=%s, max_backoff=%s)",
		os.Getpid(), opts.WorkDir, opts.MinBackoff, opts.MaxBackoff)

	backoff := opts.MinBackoff
	for {
		if ctx.Err() != nil {
			logger.Printf("watchdog: signal received; exiting")
			return nil
		}
		if stopMarkerExists(stopFile) {
			_ = os.Remove(stopFile)
			logger.Printf("watchdog: stop requested; exiting")
			return nil
		}

		startTime := time.Now()
		exitCode, stderrTail, stoppedByRequest, runErr := runWatchdogChild(ctx, opts, stopFile, agentPIDFile, logger)
		uptime := time.Since(startTime).Round(time.Millisecond)
		if stoppedByRequest {
			logger.Printf("watchdog: stopped child cleanly (uptime=%s); exiting", uptime)
			return nil
		}
		if uptime >= opts.StableUptime {
			backoff = opts.MinBackoff
		}

		if stderrTail != "" {
			logger.Printf("watchdog: child exited (uptime=%s, code=%d, err=%v, stderr=%q); restarting in %s",
				uptime, exitCode, runErr, stderrTail, backoff)
		} else {
			logger.Printf("watchdog: child exited (uptime=%s, code=%d, err=%v); restarting in %s",
				uptime, exitCode, runErr, backoff)
		}

		if waitWatchdogBackoff(ctx, backoff, opts.PollInterval, stopFile) {
			logger.Printf("watchdog: stop requested during backoff; exiting")
			return nil
		}
		backoff = min(backoff*2, opts.MaxBackoff)
	}
}

func runWatchdogChild(
	ctx context.Context,
	opts watchdogOptions,
	stopFile, agentPIDFile string,
	logger *log.Logger,
) (exitCode int, stderrTail string, stopped bool, err error) {
	cmd := exec.Command(opts.BinaryPath, opts.ChildArgs...)
	cmd.Dir = opts.WorkDir
	if len(opts.ChildEnv) > 0 {
		cmd.Env = opts.ChildEnv
	}
	cmd.Stdout = io.Discard
	tail := newTailBuffer(maxWatchdogStderrBytes)
	cmd.Stderr = tail
	configureWatchdogChildCmd(cmd)

	if startErr := cmd.Start(); startErr != nil {
		return -1, "", false, startErr
	}
	pid := cmd.Process.Pid
	_ = writePIDFile(agentPIDFile, pid)
	logger.Printf("watchdog: spawned child (pid=%d)", pid)

	done := make(chan error, 1)
	go func() {
		done <- cmd.Wait()
	}()

	tk := time.NewTicker(opts.PollInterval)
	defer tk.Stop()
	for {
		select {
		case waitErr := <-done:
			_ = os.Remove(agentPIDFile)
			if stopMarkerExists(stopFile) {
				_ = os.Remove(stopFile)
				return exitCodeOf(waitErr), tail.String(), true, waitErr
			}
			return exitCodeOf(waitErr), tail.String(), ctx.Err() != nil, waitErr
		case <-ctx.Done():
			_ = killProcessTree(cmd)
			waitErr := <-done
			_ = os.Remove(agentPIDFile)
			return exitCodeOf(waitErr), tail.String(), true, waitErr
		case <-tk.C:
			if stopMarkerExists(stopFile) {
				_ = killProcessTree(cmd)
				waitErr := <-done
				_ = os.Remove(agentPIDFile)
				_ = os.Remove(stopFile)
				return exitCodeOf(waitErr), tail.String(), true, waitErr
			}
		}
	}
}

func waitWatchdogBackoff(ctx context.Context, delay, poll time.Duration, stopFile string) bool {
	timer := time.NewTimer(delay)
	defer timer.Stop()
	tk := time.NewTicker(poll)
	defer tk.Stop()
	for {
		select {
		case <-ctx.Done():
			return true
		case <-timer.C:
			if stopMarkerExists(stopFile) {
				_ = os.Remove(stopFile)
				return true
			}
			return false
		case <-tk.C:
			if stopMarkerExists(stopFile) {
				_ = os.Remove(stopFile)
				return true
			}
		}
	}
}

func exitCodeOf(err error) int {
	if err == nil {
		return 0
	}
	var ee *exec.ExitError
	if errors.As(err, &ee) {
		return ee.ExitCode()
	}
	return -1
}

func stopMarkerExists(path string) bool {
	_, err := os.Stat(path)
	return err == nil
}

func writePIDFile(path string, pid int) error {
	return os.WriteFile(path, []byte(strconv.Itoa(pid)+"\n"), 0o600)
}

func formatWatchdogStatusHint(workDir string) string {
	b, err := os.ReadFile(filepath.Join(workDir, watchdogPIDFileName))
	if err != nil {
		return ""
	}
	return fmt.Sprintf("watchdog_pid=%s", strings.TrimSpace(string(b)))
}
