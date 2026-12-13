package provider

import (
	"context"
	"io"
	"os/exec"
	"runtime"
	"sync"
	"time"

	c "github.com/Ackenieo/ssrconnecter/contracts"
)

const consoleBufferCap = 64 << 10

// ConsoleSpec configures a persistent interactive shell session.
type ConsoleSpec struct {
	Shell string
	Cwd   string
	Cols  int
	Rows  int
	Env   map[string]string
}

// ConsoleSession manages an interactive shell child process tree with bounded
// FIFO output buffering and Job Object / process-group teardown.
type ConsoleSession struct {
	cmd   *exec.Cmd
	stdin io.WriteCloser
	tree  *processTree

	writeMu   sync.Mutex
	mu        sync.Mutex
	buf       []byte
	eof       bool
	exited    bool
	exitCode  int
	closed    bool
	cols      int
	rows      int
	notifyCh  chan struct{}
	doneCh    chan struct{}
	closeOnce sync.Once
}

// OpenConsole starts an interactive shell bound to the provider process tree.
func OpenConsole(_ context.Context, spec ConsoleSpec) (*ConsoleSession, error) {
	shell := spec.Shell
	if shell == "" {
		if runtime.GOOS == "windows" {
			shell = "cmd.exe"
		} else {
			shell = "/bin/sh"
		}
	}
	cmd := exec.Command(shell)
	if spec.Cwd != "" {
		cmd.Dir = spec.Cwd
	}
	cmd.Env = mergeEnv(spec.Env)
	prepareCommand(cmd)

	stdin, err := cmd.StdinPipe()
	if err != nil {
		return nil, c.Errorf(c.CodeInternal, "console stdin pipe: %v", err)
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		_ = stdin.Close()
		return nil, c.Errorf(c.CodeInternal, "console stdout pipe: %v", err)
	}
	stderr, err := cmd.StderrPipe()
	if err != nil {
		_ = stdin.Close()
		return nil, c.Errorf(c.CodeInternal, "console stderr pipe: %v", err)
	}

	if err := cmd.Start(); err != nil {
		_ = stdin.Close()
		return nil, c.Errorf(c.CodeInternal, "start console shell %q: %v", shell, err)
	}
	tree, err := attachProcessTree(cmd)
	if err != nil {
		_ = stdin.Close()
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
		return nil, c.Errorf(c.CodeInternal, "attach console process tree: %v", err)
	}

	sess := &ConsoleSession{
		cmd:      cmd,
		stdin:    stdin,
		tree:     tree,
		cols:     spec.Cols,
		rows:     spec.Rows,
		notifyCh: make(chan struct{}, 1),
		doneCh:   make(chan struct{}),
	}

	var readWG sync.WaitGroup
	readWG.Add(2)
	go sess.pumpReader(&readWG, stdout)
	go sess.pumpReader(&readWG, stderr)

	go func() {
		readWG.Wait()
		waitErr := cmd.Wait()
		code := exitCodeFromErr(waitErr)
		sess.mu.Lock()
		sess.exited = true
		sess.exitCode = code
		sess.eof = true
		sess.mu.Unlock()
		sess.signal()
		close(sess.doneCh)
	}()

	return sess, nil
}

func (s *ConsoleSession) pumpReader(wg *sync.WaitGroup, r io.Reader) {
	defer wg.Done()
	tmp := make([]byte, 4096)
	for {
		n, err := r.Read(tmp)
		if n > 0 {
			s.appendOutput(tmp[:n])
		}
		if err != nil {
			return
		}
	}
}

func (s *ConsoleSession) appendOutput(chunk []byte) {
	s.mu.Lock()
	if len(chunk) >= consoleBufferCap {
		s.buf = append(s.buf[:0], chunk[len(chunk)-consoleBufferCap:]...)
	} else {
		if overflow := len(s.buf) + len(chunk) - consoleBufferCap; overflow > 0 {
			s.buf = append(s.buf[:0], s.buf[overflow:]...)
		}
		s.buf = append(s.buf, chunk...)
	}
	s.mu.Unlock()
	s.signal()
}

func (s *ConsoleSession) signal() {
	select {
	case s.notifyCh <- struct{}{}:
	default:
	}
}

// Write writes input bytes to the console stdin pipe.
func (s *ConsoleSession) Write(p []byte) (int, error) {
	s.mu.Lock()
	closed := s.closed || s.exited
	w := s.stdin
	s.mu.Unlock()
	if closed || w == nil {
		return 0, c.Errorf(c.CodeConflict, "console session is closed")
	}
	s.writeMu.Lock()
	n, err := w.Write(p)
	s.writeMu.Unlock()
	if err != nil {
		return n, c.Errorf(c.CodeConflict, "write console stdin: %v", err)
	}
	return n, nil
}

// Read returns buffered output up to maxBytes.
// When wait == 0 it blocks until data arrives, EOF, or ctx cancels.
// When wait > 0 it waits up to wait before returning (nil, false, nil).
// When wait < 0 it performs an immediate non-blocking read.
func (s *ConsoleSession) Read(ctx context.Context, maxBytes int, wait time.Duration) ([]byte, bool, error) {
	if maxBytes <= 0 || maxBytes > c.MaxConsoleFrameBytes {
		maxBytes = c.MaxConsoleFrameBytes
	}
	if chunk, eof, ready := s.popOutput(maxBytes); ready {
		return chunk, eof, nil
	}
	if wait < 0 {
		return nil, false, nil
	}

	var timer *time.Timer
	var timerCh <-chan time.Time
	if wait > 0 {
		timer = time.NewTimer(wait)
		defer timer.Stop()
		timerCh = timer.C
	}

	for {
		select {
		case <-s.notifyCh:
			if chunk, eof, ready := s.popOutput(maxBytes); ready {
				return chunk, eof, nil
			}
		case <-s.doneCh:
			chunk, eof, _ := s.popOutput(maxBytes)
			return chunk, eof, nil
		case <-timerCh:
			chunk, eof, _ := s.popOutput(maxBytes)
			return chunk, eof, nil
		case <-ctx.Done():
			return nil, false, c.Errorf(c.CodeCancelled, "console read cancelled")
		}
	}
}

func (s *ConsoleSession) popOutput(maxBytes int) ([]byte, bool, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.buf) > 0 {
		n := min(len(s.buf), maxBytes)
		chunk := make([]byte, n)
		copy(chunk, s.buf[:n])
		copy(s.buf, s.buf[n:])
		s.buf = s.buf[:len(s.buf)-n]
		return chunk, s.eof && len(s.buf) == 0, true
	}
	if s.eof {
		return nil, true, true
	}
	return nil, false, false
}

// Resize records updated terminal dimensions.
func (s *ConsoleSession) Resize(cols, rows int) error {
	s.mu.Lock()
	s.cols = cols
	s.rows = rows
	s.mu.Unlock()
	return nil
}

// Status reports whether the underlying shell has exited and its exit code.
func (s *ConsoleSession) Status() (bool, int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.exited, s.exitCode
}

// Close terminates the process tree idempotently and waits for cleanup.
func (s *ConsoleSession) Close() error {
	s.closeOnce.Do(func() {
		s.mu.Lock()
		s.closed = true
		w := s.stdin
		s.mu.Unlock()
		if w != nil {
			_ = w.Close()
		}
		if s.tree != nil {
			_ = s.tree.Terminate(context.Background())
			s.tree.Close()
		}
		<-s.doneCh
	})
	return nil
}
