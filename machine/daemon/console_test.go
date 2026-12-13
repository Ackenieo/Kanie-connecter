package daemon

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"

	c "github.com/Ackenieo/ssrconnecter/contracts"
	"github.com/Ackenieo/ssrconnecter/contracts/fakes"
)

func TestDaemonConsoleMCPToolsCapAndIdleEviction(t *testing.T) {
	workDir := t.TempDir()
	clk := fakes.NewClock()
	d := New(Config{WorkDir: workDir, Clock: clk, AgentVersion: "test-cns"}, fakes.NewWorkspace(clk))
	stop, err := d.startMCPServer()
	if err != nil {
		t.Fatal(err)
	}
	defer stop()
	defer d.cancelAllSessions("test done")

	ep, sec := d.LocalMCPEndpoint()
	call := func(name string, args any) c.ToolResult {
		t.Helper()
		payload, _ := json.Marshal(map[string]any{
			"jsonrpc": "2.0",
			"id":      1,
			"method":  "tools/call",
			"params":  map[string]any{"name": name, "arguments": args},
		})
		req, _ := http.NewRequest(http.MethodPost, ep, strings.NewReader(string(payload)))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Authorization", "Bearer "+sec)
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		var out struct {
			Result c.ToolResult `json:"result"`
		}
		if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
			t.Fatal(err)
		}
		return out.Result
	}

	// Open session, run command, read output, close.
	openRes := call(c.ToolConsoleOpen, map[string]any{})
	if openRes.IsError {
		t.Fatalf("console_open failed: %+v", openRes)
	}
	var opened c.ConsoleOpenResult
	_ = json.Unmarshal([]byte(openRes.Content[0].Text), &opened)
	if !opened.Session.Valid() {
		t.Fatalf("invalid ConsoleID: %q", opened.Session)
	}

	wRes := call(c.ToolConsoleWrite, map[string]any{"session": opened.Session, "data": "echo daemon-mcp-console\n"})
	if wRes.IsError {
		t.Fatalf("console_write failed: %+v", wRes)
	}

	var buf strings.Builder
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) && !strings.Contains(buf.String(), "daemon-mcp-console") {
		rRes := call(c.ToolConsoleRead, map[string]any{"session": opened.Session, "wait_ms": 200})
		if rRes.IsError {
			t.Fatalf("console_read failed: %+v", rRes)
		}
		var rr c.ConsoleReadResult
		_ = json.Unmarshal([]byte(rRes.Content[0].Text), &rr)
		buf.WriteString(rr.Data)
	}
	if !strings.Contains(buf.String(), "daemon-mcp-console") {
		t.Fatalf("expected output from console_read, got %q", buf.String())
	}

	cRes := call(c.ToolConsoleClose, map[string]any{"session": opened.Session})
	if cRes.IsError {
		t.Fatalf("console_close failed: %+v", cRes)
	}

	// Cap at maxLocalConsoles (4) -> 5th rejected; after advancing clock 10m -> evicted.
	for i := 0; i < maxLocalConsoles; i++ {
		if r := call(c.ToolConsoleOpen, map[string]any{}); r.IsError {
			t.Fatalf("open %d failed: %+v", i, r)
		}
	}
	if r := call(c.ToolConsoleOpen, map[string]any{}); !r.IsError || !strings.Contains(r.Content[0].Text, "quota_exceeded") {
		t.Fatalf("expected quota_exceeded on 5th console, got %+v", r)
	}
	clk.Advance(consoleIdleTTL + time.Second)
	if r := call(c.ToolConsoleOpen, map[string]any{}); r.IsError {
		t.Fatalf("expected open after idle eviction to succeed, got %+v", r)
	}
}

func TestDaemonConsoleWSFullDuplex(t *testing.T) {
	clk := fakes.NewClock()
	sid := c.NewConsoleID()
	openedCh := make(chan c.ConsoleOpened, 1)
	outCh := make(chan string, 16)
	exitCh := make(chan c.ConsoleExit, 1)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := websocket.Accept(w, r, nil)
		if err != nil {
			return
		}
		defer conn.CloseNow()
		ctx := r.Context()

		_, _, _ = conn.Read(ctx) // hello
		sendFrame(ctx, conn, c.MsgWelcome, c.Welcome{
			Session: "s1", ServerTime: clk.Now(), HeartbeatSeconds: 30, LeaseSeconds: 90,
		})
		sendFrame(ctx, conn, c.MsgConsoleOpen, c.ConsoleOpen{Session: sid})

		sentCmd := false
		sentClose := false
		var acc strings.Builder
		for {
			_, raw, err := conn.Read(ctx)
			if err != nil {
				return
			}
			var env c.Envelope
			if json.Unmarshal(raw, &env) != nil {
				continue
			}
			switch env.Type {
			case c.MsgConsoleOpened:
				var op c.ConsoleOpened
				_ = env.Decode(&op)
				openedCh <- op
				if !sentCmd {
					sentCmd = true
					sendFrame(ctx, conn, c.MsgConsoleData, c.ConsoleData{
						Session: sid, Stream: "in", Data: []byte("echo ws-duplex-ok\n"),
					})
				}
			case c.MsgConsoleData:
				var dt c.ConsoleData
				_ = env.Decode(&dt)
				sendFrame(ctx, conn, c.MsgConsoleAck, c.ConsoleAck{Session: sid, Bytes: len(dt.Data)})
				acc.Write(dt.Data)
				outCh <- acc.String()
				if strings.Contains(acc.String(), "ws-duplex-ok") && !sentClose {
					sentClose = true
					sendFrame(ctx, conn, c.MsgConsoleClose, c.ConsoleClose{Session: sid, Reason: "done"})
				}
			case c.MsgConsoleExit:
				var ex c.ConsoleExit
				_ = env.Decode(&ex)
				exitCh <- ex
			}
		}
	}))
	defer srv.Close()

	wsURL := "ws" + strings.TrimPrefix(srv.URL, "http")
	d := New(Config{
		CloudURL:          wsURL,
		Token:             "tok",
		WorkDir:           t.TempDir(),
		MachineID:         c.NewMachineID(),
		Clock:             clk,
		ReconnectBase:     10 * time.Millisecond,
		ReconnectMax:      50 * time.Millisecond,
		HeartbeatInterval: time.Minute,
	}, fakes.NewWorkspace(clk))

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	runErr := make(chan error, 1)
	go func() { runErr <- d.Run(ctx) }()

	op := <-openedCh
	if op.Error != nil || op.Session != sid {
		t.Fatalf("unexpected ConsoleOpened: %+v", op)
	}
	ex := <-exitCh
	if ex.Session != sid {
		t.Fatalf("unexpected ConsoleExit: %+v", ex)
	}

	cancel()
	if err := <-runErr; err != nil {
		t.Fatalf("daemon run err: %v", err)
	}
}
