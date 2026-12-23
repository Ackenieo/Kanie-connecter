package daemon

import (
	"context"
	"encoding/json"
	"sync"
	"time"

	c "github.com/machine-mesh/mesh/contracts"
	"github.com/machine-mesh/mesh/machine/provider"
)

const (
	maxLocalConsoles   = 4
	consoleIdleTTL     = 10 * time.Minute
	maxPendingCmdBytes = 4096
)

type daemonConsole struct {
	id           c.ConsoleID
	sess         *provider.ConsoleSession
	remoteRelay  bool
	remoteCaller c.MachineID
	cancel       context.CancelFunc

	mu          sync.Mutex
	lastActive  time.Time
	pendingLine []byte

	creditMu sync.Mutex
	credit   int
	creditCh chan struct{}
}

// filterCommandInput tracks line-buffered terminal input for remote callers and
// checks every submitted command line against check before forwarding to the PTY.
func (dc *daemonConsole) filterCommandInput(data []byte, check func(cmd string) error) error {
	if check == nil || len(data) == 0 {
		return nil
	}
	dc.mu.Lock()
	defer dc.mu.Unlock()

	for _, b := range data {
		switch b {
		case '\r', '\n':
			line := string(dc.pendingLine)
			dc.pendingLine = dc.pendingLine[:0]
			if line != "" {
				if err := check(line); err != nil {
					return err
				}
			}
		case 0x03, 0x15: // Ctrl+C / Ctrl+U clears the active shell line
			dc.pendingLine = dc.pendingLine[:0]
		case 0x08, 0x7f: // Backspace / DEL
			if len(dc.pendingLine) > 0 {
				dc.pendingLine = dc.pendingLine[:len(dc.pendingLine)-1]
			}
		default:
			if len(dc.pendingLine) < maxPendingCmdBytes {
				dc.pendingLine = append(dc.pendingLine, b)
			}
		}
	}
	return nil
}

func (dc *daemonConsole) touch(now time.Time) {
	dc.mu.Lock()
	dc.lastActive = now
	dc.mu.Unlock()
}

func (dc *daemonConsole) isIdle(now time.Time) bool {
	dc.mu.Lock()
	defer dc.mu.Unlock()
	return !dc.remoteRelay && now.Sub(dc.lastActive) >= consoleIdleTTL
}

func (dc *daemonConsole) waitAndConsumeCredit(ctx context.Context, n int) bool {
	for {
		dc.creditMu.Lock()
		if dc.credit > 0 {
			dc.credit -= n
			dc.creditMu.Unlock()
			return true
		}
		dc.creditMu.Unlock()

		select {
		case <-dc.creditCh:
		case <-ctx.Done():
			return false
		}
	}
}

func (dc *daemonConsole) addCredit(n int) {
	if n <= 0 {
		return
	}
	dc.creditMu.Lock()
	dc.credit += n
	if dc.credit > 2*c.ConsoleWindowBytes {
		dc.credit = 2 * c.ConsoleWindowBytes
	}
	dc.creditMu.Unlock()
	select {
	case dc.creditCh <- struct{}{}:
	default:
	}
}

func (d *Daemon) evictIdleConsoles() {
	now := d.clock.Now()
	d.mu.Lock()
	var stale []*daemonConsole
	for id, dc := range d.consoles {
		if dc.isIdle(now) {
			stale = append(stale, dc)
			delete(d.consoles, id)
		}
	}
	d.mu.Unlock()

	for _, dc := range stale {
		if dc.cancel != nil {
			dc.cancel()
		}
		_ = dc.sess.Close()
	}
}

func (d *Daemon) registerConsole(id c.ConsoleID, dc *daemonConsole) error {
	d.evictIdleConsoles()
	d.mu.Lock()
	defer d.mu.Unlock()
	if _, exists := d.consoles[id]; exists {
		return c.Errorf(c.CodeConflict, "console %s already exists", id)
	}
	if len(d.consoles) >= maxLocalConsoles {
		return c.Errorf(c.CodeQuotaExceeded, "console session limit (%d) reached", maxLocalConsoles)
	}
	d.consoles[id] = dc
	return nil
}

func (d *Daemon) getConsole(id c.ConsoleID) *daemonConsole {
	d.mu.Lock()
	dc := d.consoles[id]
	d.mu.Unlock()
	return dc
}

func (d *Daemon) deleteConsole(id c.ConsoleID) *daemonConsole {
	d.mu.Lock()
	dc := d.consoles[id]
	if dc != nil {
		delete(d.consoles, id)
	}
	d.mu.Unlock()
	return dc
}

func (d *Daemon) defaultConsoleCwd(at *activeTask, explicit string) string {
	if explicit != "" {
		return explicit
	}
	if at != nil && at.wsHandle.Root != "" {
		return at.wsHandle.Root
	}
	return d.cfg.WorkDir
}

func (d *Daemon) toolConsoleOpen(ctx context.Context, at *activeTask, caller c.MachineID, rawArgs json.RawMessage) (c.ConsoleOpenResult, error) {
	var args c.ConsoleOpenArgs
	if err := json.Unmarshal(rawArgs, &args); err != nil {
		return c.ConsoleOpenResult{}, c.Errorf(c.CodeInvalidArgument, "console_open args: %v", err)
	}
	if args.Shell != "" {
		if err := d.authorizeInboundPeerCommand(caller, args.Shell); err != nil {
			return c.ConsoleOpenResult{}, err
		}
	}
	d.evictIdleConsoles()
	d.mu.Lock()
	full := len(d.consoles) >= maxLocalConsoles
	d.mu.Unlock()
	if full {
		return c.ConsoleOpenResult{}, c.Errorf(c.CodeQuotaExceeded, "console session limit (%d) reached", maxLocalConsoles)
	}

	sess, err := provider.OpenConsole(ctx, provider.ConsoleSpec{
		Shell: args.Shell,
		Cwd:   d.defaultConsoleCwd(at, args.Cwd),
		Cols:  args.Cols,
		Rows:  args.Rows,
		Env:   args.Env,
	})
	if err != nil {
		return c.ConsoleOpenResult{}, err
	}
	id := c.NewConsoleID()
	dc := &daemonConsole{
		id:           id,
		sess:         sess,
		remoteCaller: caller,
		lastActive:   d.clock.Now(),
	}
	if err := d.registerConsole(id, dc); err != nil {
		_ = sess.Close()
		return c.ConsoleOpenResult{}, err
	}
	return c.ConsoleOpenResult{Session: id}, nil
}

func (d *Daemon) toolConsoleWrite(caller c.MachineID, rawArgs json.RawMessage) (c.ConsoleWriteResult, error) {
	var args c.ConsoleWriteArgs
	if err := json.Unmarshal(rawArgs, &args); err != nil || args.Session == "" {
		return c.ConsoleWriteResult{}, c.Errorf(c.CodeInvalidArgument, "session and data required")
	}
	if len(args.Data) > c.MaxConsoleFrameBytes {
		return c.ConsoleWriteResult{}, c.Errorf(c.CodeInvalidArgument, "data exceeds %d bytes", c.MaxConsoleFrameBytes)
	}
	dc := d.getConsole(args.Session)
	if dc == nil {
		return c.ConsoleWriteResult{}, c.Errorf(c.CodeNotFound, "console session %s", args.Session)
	}
	effectiveCaller := caller
	if effectiveCaller == "" {
		effectiveCaller = dc.remoteCaller
	}
	if effectiveCaller != "" {
		if err := dc.filterCommandInput([]byte(args.Data), func(cmd string) error {
			return d.authorizeInboundPeerCommand(effectiveCaller, cmd)
		}); err != nil {
			return c.ConsoleWriteResult{}, err
		}
	}
	n, err := dc.sess.Write([]byte(args.Data))
	if err != nil {
		return c.ConsoleWriteResult{}, err
	}
	dc.touch(d.clock.Now())
	return c.ConsoleWriteResult{Written: n}, nil
}

func (d *Daemon) toolConsoleRead(ctx context.Context, rawArgs json.RawMessage) (c.ConsoleReadResult, error) {
	var args c.ConsoleReadArgs
	if err := json.Unmarshal(rawArgs, &args); err != nil || args.Session == "" {
		return c.ConsoleReadResult{}, c.Errorf(c.CodeInvalidArgument, "session required")
	}
	dc := d.getConsole(args.Session)
	if dc == nil {
		return c.ConsoleReadResult{}, c.Errorf(c.CodeNotFound, "console session %s", args.Session)
	}
	maxBytes := args.MaxBytes
	if maxBytes <= 0 || maxBytes > c.MaxConsoleFrameBytes {
		maxBytes = c.MaxConsoleFrameBytes
	}
	waitMS := args.WaitMS
	if waitMS <= 0 {
		waitMS = 1000
	}
	if waitMS > 30000 {
		waitMS = 30000
	}

	chunk, eof, err := dc.sess.Read(ctx, maxBytes, time.Duration(waitMS)*time.Millisecond)
	if err != nil {
		return c.ConsoleReadResult{}, err
	}
	dc.touch(d.clock.Now())
	exited, code := dc.sess.Status()
	res := c.ConsoleReadResult{
		Data:   string(chunk),
		EOF:    eof,
		Exited: exited,
	}
	if exited {
		res.ExitCode = &code
	}
	return res, nil
}

func (d *Daemon) toolConsoleClose(rawArgs json.RawMessage) (c.ConsoleCloseResult, error) {
	var args c.ConsoleCloseArgs
	if err := json.Unmarshal(rawArgs, &args); err != nil || args.Session == "" {
		return c.ConsoleCloseResult{}, c.Errorf(c.CodeInvalidArgument, "session required")
	}
	dc := d.deleteConsole(args.Session)
	if dc == nil {
		return c.ConsoleCloseResult{}, c.Errorf(c.CodeNotFound, "console session %s", args.Session)
	}
	if dc.cancel != nil {
		dc.cancel()
	}
	_ = dc.sess.Close()
	exited, code := dc.sess.Status()
	res := c.ConsoleCloseResult{Closed: true}
	if exited {
		res.ExitCode = &code
	}
	return res, nil
}

func (d *Daemon) handleConsoleOpen(runCtx context.Context, replyTo c.MessageID, open c.ConsoleOpen) {
	replyErr := func(err error) {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_, _ = d.sendEnvelopeWithID(ctx, c.MsgConsoleOpened, c.ConsoleOpened{
			Session: open.Session,
			Error:   asContractErr(err),
		}, replyTo)
	}
	if open.Session == "" {
		replyErr(c.Errorf(c.CodeInvalidArgument, "session required"))
		return
	}
	d.evictIdleConsoles()
	d.mu.Lock()
	full := len(d.consoles) >= maxLocalConsoles
	d.mu.Unlock()
	if full {
		replyErr(c.Errorf(c.CodeQuotaExceeded, "console session limit (%d) reached", maxLocalConsoles))
		return
	}

	sess, err := provider.OpenConsole(runCtx, provider.ConsoleSpec{
		Shell: open.Shell,
		Cwd:   d.defaultConsoleCwd(nil, open.Cwd),
		Cols:  open.Cols,
		Rows:  open.Rows,
		Env:   open.Env,
	})
	if err != nil {
		replyErr(err)
		return
	}

	cCtx, cCancel := context.WithCancel(runCtx)
	dc := &daemonConsole{
		id:          open.Session,
		sess:        sess,
		remoteRelay: true,
		cancel:      cCancel,
		lastActive:  d.clock.Now(),
		credit:      c.ConsoleWindowBytes,
		creditCh:    make(chan struct{}, 1),
	}
	if err := d.registerConsole(open.Session, dc); err != nil {
		cCancel()
		_ = sess.Close()
		replyErr(err)
		return
	}

	sendCtx, sendCancel := context.WithTimeout(context.Background(), 5*time.Second)
	_, sendErr := d.sendEnvelopeWithID(sendCtx, c.MsgConsoleOpened, c.ConsoleOpened{Session: open.Session}, replyTo)
	sendCancel()
	if sendErr != nil {
		d.deleteConsole(open.Session)
		cCancel()
		_ = sess.Close()
		return
	}

	d.wg.Add(1)
	go d.pumpConsoleOutput(cCtx, dc)
}

func (d *Daemon) pumpConsoleOutput(ctx context.Context, dc *daemonConsole) {
	defer d.wg.Done()
	defer func() {
		d.deleteConsole(dc.id)
		_ = dc.sess.Close()
		_, code := dc.sess.Status()
		exitCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		_ = d.sendEnvelope(exitCtx, c.MsgConsoleExit, c.ConsoleExit{
			Session:  dc.id,
			ExitCode: code,
		})
		cancel()
	}()

	for {
		chunk, eof, err := dc.sess.Read(ctx, c.MaxConsoleFrameBytes, 0)
		if len(chunk) > 0 {
			if !dc.waitAndConsumeCredit(ctx, len(chunk)) {
				return
			}
			dc.touch(d.clock.Now())
			if sendErr := d.sendEnvelope(ctx, c.MsgConsoleData, c.ConsoleData{
				Session: dc.id,
				Stream:  "out",
				Data:    chunk,
			}); sendErr != nil {
				return
			}
		}
		if eof || err != nil {
			return
		}
	}
}

func (d *Daemon) handleConsoleData(msg c.ConsoleData) {
	if msg.Stream != "" && msg.Stream != "in" {
		return
	}
	dc := d.getConsole(msg.Session)
	if dc == nil {
		return
	}
	if len(msg.Data) > 0 {
		_, _ = dc.sess.Write(msg.Data)
		dc.touch(d.clock.Now())
	}
}

func (d *Daemon) handleConsoleResize(msg c.ConsoleResize) {
	dc := d.getConsole(msg.Session)
	if dc == nil {
		return
	}
	_ = dc.sess.Resize(msg.Cols, msg.Rows)
}

func (d *Daemon) handleConsoleAck(msg c.ConsoleAck) {
	dc := d.getConsole(msg.Session)
	if dc == nil {
		return
	}
	dc.addCredit(msg.Bytes)
}

func (d *Daemon) handleConsoleClose(msg c.ConsoleClose) {
	dc := d.deleteConsole(msg.Session)
	if dc == nil {
		return
	}
	if dc.cancel != nil {
		dc.cancel()
	}
	_ = dc.sess.Close()
}
