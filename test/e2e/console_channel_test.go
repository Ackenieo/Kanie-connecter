package e2e_test

import (
	"context"
	"encoding/json"
	"net/http"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/coder/websocket/wsjson"

	c "github.com/Ackenieo/ssrconnecter/contracts"
	"github.com/Ackenieo/ssrconnecter/machine/daemon"
	"github.com/Ackenieo/ssrconnecter/machine/wsclient"
)

func TestInteractiveConsoleChannelE2E(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 25*time.Second)
	defer cancel()

	stack := newRealStack(t)

	alice := runMeshctlJSON[c.User](t, stack.httpSrv.URL, stack.adminToken, "user", "create", "--name", "alice-cns", "--role", "member")
	_, userTok, err := stack.dir.CreateUserToken(ctx, alice.ID, "laptop")
	if err != nil {
		t.Fatal(err)
	}
	regA := runMeshctlJSON[c.RegisterMachineResponse](t, stack.httpSrv.URL, stack.adminToken, "machine", "register", "--name", "cns-a", "--owner", string(alice.ID))
	regB := runMeshctlJSON[c.RegisterMachineResponse](t, stack.httpSrv.URL, stack.adminToken, "machine", "register", "--name", "cns-b", "--owner", string(alice.ID))

	dCtx, dCancel := context.WithCancel(ctx)
	dA := daemon.New(daemon.Config{CloudURL: stack.wsURL(), Token: regA.Token, WorkDir: t.TempDir(), Provider: "script", Clock: stack.clk, HeartbeatInterval: 5 * time.Minute}, wsclient.NewInMemory(stack.clk))
	dB := daemon.New(daemon.Config{CloudURL: stack.wsURL(), Token: regB.Token, WorkDir: t.TempDir(), Provider: "script", Clock: stack.clk, HeartbeatInterval: 5 * time.Minute}, wsclient.NewInMemory(stack.clk))

	errA := make(chan error, 1)
	errB := make(chan error, 1)
	go func() { errA <- dA.Run(dCtx) }()
	go func() { errB <- dB.Run(dCtx) }()
	t.Cleanup(func() {
		dCancel()
		<-errA
		<-errB
	})

	waitUntil(t, 5*time.Second, "machines A and B online with local MCP", func() bool {
		ep, sec := dA.LocalMCPEndpoint()
		if ep == "" || sec == "" {
			return false
		}
		list := runMeshctlJSON[c.ListMachinesResponse](t, stack.httpSrv.URL, stack.adminToken, "machine", "list")
		on := map[c.MachineID]bool{}
		for _, m := range list.Machines {
			on[m.ID] = m.Online
		}
		return on[regA.Machine.ID] && on[regB.Machine.ID]
	})

	// Test 1: Agent MCP stateful multi-turn console via mesh_machine_call (zero tasks, zero admin token).
	epA, secA := dA.LocalMCPEndpoint()
	openRes := callLocalMCPTool(t, ctx, epA, secA, c.ToolMachineCall, map[string]any{
		"machine":   regB.Machine.ID,
		"tool":      c.ToolConsoleOpen,
		"arguments": map[string]any{},
	})
	if openRes.IsError {
		t.Fatalf("remote console_open failed: %+v", openRes)
	}
	var opened c.ConsoleOpenResult
	_ = json.Unmarshal([]byte(openRes.Content[0].Text), &opened)
	if !opened.Session.Valid() {
		t.Fatalf("invalid ConsoleID: %q", opened.Session)
	}

	setCmd := "MESH_VAR=mesh42\necho VAL=$MESH_VAR\n"
	if runtime.GOOS == "windows" {
		setCmd = "set MESH_VAR=mesh42\necho VAL=%MESH_VAR%\n"
	}
	wRes := callLocalMCPTool(t, ctx, epA, secA, c.ToolMachineCall, map[string]any{
		"machine": regB.Machine.ID,
		"tool":    c.ToolConsoleWrite,
		"arguments": map[string]any{
			"session": opened.Session,
			"data":    setCmd,
		},
	})
	if wRes.IsError {
		t.Fatalf("remote console_write failed: %+v", wRes)
	}

	var seen strings.Builder
	deadline := time.Now().Add(6 * time.Second)
	for time.Now().Before(deadline) && !strings.Contains(seen.String(), "VAL=mesh42") {
		rRes := callLocalMCPTool(t, ctx, epA, secA, c.ToolMachineCall, map[string]any{
			"machine": regB.Machine.ID,
			"tool":    c.ToolConsoleRead,
			"arguments": map[string]any{
				"session": opened.Session,
				"wait_ms": 250,
			},
		})
		if rRes.IsError {
			t.Fatalf("remote console_read failed: %+v", rRes)
		}
		var rr c.ConsoleReadResult
		_ = json.Unmarshal([]byte(rRes.Content[0].Text), &rr)
		seen.WriteString(rr.Data)
	}
	if !strings.Contains(seen.String(), "VAL=mesh42") {
		t.Fatalf("expected stateful env var output VAL=mesh42, got %q", seen.String())
	}

	cRes := callLocalMCPTool(t, ctx, epA, secA, c.ToolMachineCall, map[string]any{
		"machine":   regB.Machine.ID,
		"tool":      c.ToolConsoleClose,
		"arguments": map[string]any{"session": opened.Session},
	})
	if cRes.IsError {
		t.Fatalf("remote console_close failed: %+v", cRes)
	}

	// Test 2: Full-duplex human WebSocket attach via RouteConsoleAttach with user token (ut_...).
	wsAttachURL := "ws" + strings.TrimPrefix(stack.httpSrv.URL, "http") + c.RouteConsoleAttach + "?machine=" + string(regB.Machine.ID)
	hdr := http.Header{"Authorization": {"Bearer " + userTok}}
	conn, _, err := websocket.Dial(ctx, wsAttachURL, &websocket.DialOptions{HTTPHeader: hdr})
	if err != nil {
		t.Fatalf("console attach dial: %v", err)
	}
	defer conn.CloseNow()

	inEnv, _ := c.NewEnvelope(c.MsgConsoleData, c.ConsoleData{
		Stream: "in",
		Data:   []byte("echo attach-e2e\nexit 0\n"),
	})
	if err := wsjson.Write(ctx, conn, inEnv); err != nil {
		t.Fatalf("write console input: %v", err)
	}

	var outAcc strings.Builder
	var exited bool
	for !exited {
		var env c.Envelope
		if err := wsjson.Read(ctx, conn, &env); err != nil {
			t.Fatalf("read attach frame (out=%q): %v", outAcc.String(), err)
		}
		switch env.Type {
		case c.MsgConsoleData:
			var dt c.ConsoleData
			_ = env.Decode(&dt)
			outAcc.Write(dt.Data)
			ackEnv, _ := c.NewEnvelope(c.MsgConsoleAck, c.ConsoleAck{Session: dt.Session, Bytes: len(dt.Data)})
			_ = wsjson.Write(ctx, conn, ackEnv)
		case c.MsgConsoleExit:
			var ex c.ConsoleExit
			_ = env.Decode(&ex)
			if ex.ExitCode != 0 {
				t.Fatalf("expected exit_code 0, got %+v", ex)
			}
			exited = true
		}
	}
	if !strings.Contains(outAcc.String(), "attach-e2e") {
		t.Fatalf("expected attach-e2e in output, got %q", outAcc.String())
	}
}
