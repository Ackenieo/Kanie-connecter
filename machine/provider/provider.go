// Package provider adapts vendor coding CLIs (Claude Code in v1, Codex-ready)
// into a uniform session lifecycle: spawn with injected MCP config + task
// brief, normalized event streaming, post-write workspace snapshot hooks, and
// deterministic process-tree termination (Windows Job Objects on Windows,
// process groups on Unix).
//
// Owner: Daemon Agent (machine/daemon + machine/provider + cli).
package provider

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"strings"
	"sync"

	c "github.com/machine-mesh/mesh/contracts"
)

// SpawnSpec describes one coding-agent CLI invocation.
type SpawnSpec struct {
	Task            c.TaskID
	Prompt          string
	Brief           string
	ResumeSessionID string
	Model           string
	Effort          string
	WorkspaceRoot   string
	MCPConfigPath   string
	MCPServers      []MCPServerConfig
	Env             map[string]string
}

// Event is a normalized event emitted by a running coding CLI session.
type Event struct {
	Kind      string // "text" | "tool_write" | "tool_call" | "session_init" | "exit"
	Text      string
	SessionID string
	ExitCode  int
	WroteFile bool // triggers automatic Workspace.Snapshot in daemon
}

// Session represents a running vendor CLI process tree.
type Session interface {
	ID() string
	Events() <-chan Event
	// Cancel terminates the entire process tree and waits until OS cleanup is
	// confirmed before returning.
	Cancel(ctx context.Context) error
}

// Provider launches coding CLI sessions.
type Provider interface {
	Name() string
	Spawn(ctx context.Context, spec SpawnSpec) (Session, error)
}

// RunCommand executes cmdline via the OS shell bound to the same OS process-tree
// termination mechanism used by agent sessions (Job Objects on Windows, process
// groups on Unix).
func RunCommand(ctx context.Context, cmdline, cwd string, env map[string]string) (exitCode int, stdout, stderr string, truncated bool, err error) {
	return RunCommandWithStdin(ctx, cmdline, cwd, "", env)
}

// RunCommandWithStdin executes cmdline via the OS shell and optionally pipes
// stdin as UTF-8 input into the child process.
func RunCommandWithStdin(ctx context.Context, cmdline, cwd, stdin string, env map[string]string) (exitCode int, stdout, stderr string, truncated bool, err error) {
	if cmdline == "" {
		return 0, "", "", false, c.Errorf(c.CodeInvalidArgument, "command is required")
	}
	cmd := buildShellCommand(cmdline)
	if cwd != "" {
		cmd.Dir = cwd
	}
	if stdin != "" {
		cmd.Stdin = strings.NewReader(stdin)
	}
	cmd.Env = mergeEnv(env)
	prepareCommand(cmd)

	outBuf := &limitedBuffer{limit: c.MaxToolOutput}
	errBuf := &limitedBuffer{limit: c.MaxToolOutput}
	cmd.Stdout = outBuf
	cmd.Stderr = errBuf

	if startErr := cmd.Start(); startErr != nil {
		return -1, "", "", false, c.Errorf(c.CodeInternal, "start command: %v", startErr)
	}
	tree, attachErr := attachProcessTree(cmd)
	if attachErr != nil {
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
		return -1, "", "", false, c.Errorf(c.CodeInternal, "attach process tree: %v", attachErr)
	}
	defer tree.Close()

	waitCh := make(chan error, 1)
	go func() { waitCh <- cmd.Wait() }()

	var waitErr error
	cancelled := false
	select {
	case waitErr = <-waitCh:
	case <-ctx.Done():
		cancelled = true
		_ = tree.Terminate(context.Background())
		waitErr = <-waitCh
	}

	exitCode = exitCodeFromErr(waitErr)
	stdout, truncOut := outBuf.String()
	stderr, truncErr := errBuf.String()
	truncated = truncOut || truncErr
	if cancelled {
		return exitCode, stdout, stderr, truncated, c.Errorf(c.CodeCancelled, "command cancelled: %v", ctx.Err())
	}
	return exitCode, stdout, stderr, truncated, nil
}

type limitedBuffer struct {
	mu        sync.Mutex
	buf       bytes.Buffer
	limit     int
	truncated bool
}

func (b *limitedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	rem := b.limit - b.buf.Len()
	if rem <= 0 {
		b.truncated = true
		return len(p), nil
	}
	if len(p) > rem {
		b.buf.Write(p[:rem])
		b.truncated = true
		return len(p), nil
	}
	b.buf.Write(p)
	return len(p), nil
}

func (b *limitedBuffer) String() (string, bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String(), b.truncated
}

type lineParser func(line string) []Event

type cliSession struct {
	id         string
	cmd        *exec.Cmd
	tree       *processTree
	events     chan Event
	done       chan struct{}
	cancelCh   chan struct{}
	cancelOnce sync.Once
	cleanup    func()
}

func startCLISession(ctx context.Context, binary string, args []string, spec SpawnSpec, parse lineParser) (Session, error) {
	return startCLISessionWithIO(ctx, binary, args, spec, parse, "", nil)
}

func startCLISessionWithCleanup(ctx context.Context, binary string, args []string, spec SpawnSpec, parse lineParser, cleanup func()) (Session, error) {
	return startCLISessionWithIO(ctx, binary, args, spec, parse, "", cleanup)
}

// startCLISessionWithIO starts a provider CLI process, optionally piping
// stdinText as UTF-8 bytes on stdin. Passing multiline prompts over stdin avoids
// Windows .cmd shim truncation at the first newline and shell metacharacter bugs.
func startCLISessionWithIO(ctx context.Context, binary string, args []string, spec SpawnSpec, parse lineParser, stdinText string, cleanup func()) (Session, error) {
	runCleanup := func() {
		if cleanup != nil {
			cleanup()
		}
	}
	cmd := exec.Command(binary, args...)
	if spec.WorkspaceRoot != "" {
		cmd.Dir = spec.WorkspaceRoot
	}
	if stdinText != "" {
		cmd.Stdin = strings.NewReader(stdinText)
	}
	cmd.Env = mergeEnv(spec.Env)
	prepareCommand(cmd)

	stdout, err := cmd.StdoutPipe()
	if err != nil {
		runCleanup()
		return nil, c.Errorf(c.CodeInternal, "stdout pipe: %v", err)
	}
	stderr, err := cmd.StderrPipe()
	if err != nil {
		runCleanup()
		return nil, c.Errorf(c.CodeInternal, "stderr pipe: %v", err)
	}
	if err := cmd.Start(); err != nil {
		runCleanup()
		return nil, c.Errorf(c.CodeInternal, "spawn %s: %v", binary, err)
	}
	tree, err := attachProcessTree(cmd)
	if err != nil {
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
		runCleanup()
		return nil, c.Errorf(c.CodeInternal, "attach %s process tree: %v", binary, err)
	}

	s := &cliSession{
		id:       string(c.NewAgentID()),
		cmd:      cmd,
		tree:     tree,
		events:   make(chan Event, 64),
		done:     make(chan struct{}),
		cancelCh: make(chan struct{}),
		cleanup:  cleanup,
	}

	go s.watchContext(ctx)
	go s.run(stdout, stderr, parse)
	return s, nil
}

func (s *cliSession) ID() string           { return s.id }
func (s *cliSession) Events() <-chan Event { return s.events }

func (s *cliSession) Cancel(ctx context.Context) error {
	s.terminate(ctx)
	select {
	case <-s.done:
		return nil
	case <-ctx.Done():
		return c.Errorf(c.CodeCancelled, "cancel session: %v", ctx.Err())
	}
}

func (s *cliSession) watchContext(ctx context.Context) {
	select {
	case <-ctx.Done():
		s.terminate(context.Background())
	case <-s.done:
	}
}

func (s *cliSession) terminate(ctx context.Context) {
	s.cancelOnce.Do(func() {
		close(s.cancelCh)
		_ = s.tree.Terminate(ctx)
	})
}

func (s *cliSession) run(stdout, stderr io.ReadCloser, parse lineParser) {
	defer close(s.done)
	defer close(s.events)
	defer s.tree.Close()
	defer func() {
		if s.cleanup != nil {
			s.cleanup()
		}
	}()

	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		s.scanLines(stdout, parse)
	}()
	go func() {
		defer wg.Done()
		s.scanLines(stderr, func(line string) []Event {
			return []Event{{Kind: "text", Text: line}}
		})
	}()
	wg.Wait()

	waitErr := s.cmd.Wait()
	code := exitCodeFromErr(waitErr)
	s.emit(Event{Kind: "exit", ExitCode: code})
}

const maxScanLineBytes = 1024 * 1024

func (s *cliSession) scanLines(r io.Reader, parse lineParser) {
	br := bufio.NewReaderSize(r, 64*1024)
	var buf bytes.Buffer
	oversized := false

	flushLine := func() {
		defer func() {
			buf.Reset()
			oversized = false
		}()
		if oversized {
			s.emit(Event{Kind: "text", Text: "[provider output line exceeded 1 MiB limit and was drained]"})
			return
		}
		line := strings.TrimRight(buf.String(), "\r\n")
		if line == "" {
			return
		}
		for _, ev := range parse(line) {
			s.emit(ev)
		}
	}

	for {
		chunk, err := br.ReadSlice('\n')
		if len(chunk) > 0 && !oversized {
			if buf.Len()+len(chunk) <= maxScanLineBytes {
				_, _ = buf.Write(chunk)
			} else {
				oversized = true
				buf.Reset()
			}
		}
		if errors.Is(err, bufio.ErrBufferFull) {
			// Keep draining until newline so child stdout/stderr never blocks on a full OS pipe.
			continue
		}
		if len(chunk) > 0 || buf.Len() > 0 || oversized {
			flushLine()
		}
		if err != nil {
			return
		}
	}
}

func (s *cliSession) emit(ev Event) {
	select {
	case s.events <- ev:
	case <-s.cancelCh:
	}
}

// buildFullPrompt places the user's prompt first so native CLI auto-titlers
// name the session from the user's request rather than runtime boilerplate.
func buildFullPrompt(spec SpawnSpec) string {
	if spec.Brief == "" {
		return spec.Prompt
	}
	return spec.Prompt + "\n\n---\n" + spec.Brief
}

func cloneEnv(extra map[string]string) map[string]string {
	out := make(map[string]string, len(extra)+2)
	for k, v := range extra {
		out[k] = v
	}
	return out
}

func mergeEnv(extra map[string]string) []string {
	base := os.Environ()
	if len(extra) == 0 {
		return base
	}
	out := make([]string, 0, len(base)+len(extra))
	out = append(out, base...)
	for k, v := range extra {
		out = append(out, fmt.Sprintf("%s=%s", k, v))
	}
	return out
}

func exitCodeFromErr(err error) int {
	if err == nil {
		return 0
	}
	var exitErr *exec.ExitError
	if errors.As(err, &exitErr) {
		return exitErr.ExitCode()
	}
	return -1
}
