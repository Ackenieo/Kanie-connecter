package e2e_test

import (
	"context"
	"encoding/json"
	"net/http"
	"runtime"
	"strings"
	"testing"
	"time"

	c "github.com/Ackenieo/ssrconnecter/contracts"
	"github.com/Ackenieo/ssrconnecter/machine/daemon"
	"github.com/Ackenieo/ssrconnecter/machine/wsclient"
)

func TestLocalSessionCrossMachineConsoleExec(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	stack := newRealStack(t)

	alice := runMeshctlJSON[c.User](t, stack.httpSrv.URL, stack.adminToken, "user", "create", "--name", "alice-local", "--role", "member")
	bob := runMeshctlJSON[c.User](t, stack.httpSrv.URL, stack.adminToken, "user", "create", "--name", "bob-local", "--role", "member")

	// Register mA and mB under alice (NO peer rules), and mC under bob (NO peer rules).
	regA := runMeshctlJSON[c.RegisterMachineResponse](t, stack.httpSrv.URL, stack.adminToken, "machine", "register", "--name", "alice-a", "--owner", string(alice.ID))
	regB := runMeshctlJSON[c.RegisterMachineResponse](t, stack.httpSrv.URL, stack.adminToken, "machine", "register", "--name", "alice-b", "--owner", string(alice.ID))
	regC := runMeshctlJSON[c.RegisterMachineResponse](t, stack.httpSrv.URL, stack.adminToken, "machine", "register", "--name", "bob-c", "--owner", string(bob.ID))

	dCtx, dCancel := context.WithCancel(ctx)
	dA := daemon.New(daemon.Config{CloudURL: stack.wsURL(), Token: regA.Token, WorkDir: t.TempDir(), Provider: "script", Clock: stack.clk, HeartbeatInterval: 5 * time.Minute}, wsclient.NewInMemory(stack.clk))
	dB := daemon.New(daemon.Config{CloudURL: stack.wsURL(), Token: regB.Token, WorkDir: t.TempDir(), Provider: "script", Clock: stack.clk, HeartbeatInterval: 5 * time.Minute}, wsclient.NewInMemory(stack.clk))
	dC := daemon.New(daemon.Config{CloudURL: stack.wsURL(), Token: regC.Token, WorkDir: t.TempDir(), Provider: "script", Clock: stack.clk, HeartbeatInterval: 5 * time.Minute}, wsclient.NewInMemory(stack.clk))

	errChs := make([]chan error, 3)
	for i, d := range []*daemon.Daemon{dA, dB, dC} {
		ch := make(chan error, 1)
		errChs[i] = ch
		go func(dm *daemon.Daemon, out chan error) { out <- dm.Run(dCtx) }(d, ch)
	}
	t.Cleanup(func() {
		dCancel()
		for _, ch := range errChs {
			<-ch
		}
	})

	waitUntil(t, 5*time.Second, "all 3 machines online and local MCP ready", func() bool {
		ep, sec := dA.LocalMCPEndpoint()
		if ep == "" || sec == "" {
			return false
		}
		list := runMeshctlJSON[c.ListMachinesResponse](t, stack.httpSrv.URL, stack.adminToken, "machine", "list")
		online := map[c.MachineID]bool{}
		for _, m := range list.Machines {
			online[m.ID] = m.Online
		}
		return online[regA.Machine.ID] && online[regB.Machine.ID] && online[regC.Machine.ID]
	})

	epA, secA := dA.LocalMCPEndpoint()

	// 1. Missing Bearer secret must fail with HTTP 401.
	req401, _ := http.NewRequestWithContext(ctx, http.MethodPost, epA, strings.NewReader(`{"jsonrpc":"2.0","id":1,"method":"initialize"}`))
	req401.Header.Set("Content-Type", "application/json")
	resp401, err := http.DefaultClient.Do(req401)
	if err != nil {
		t.Fatal(err)
	}
	resp401.Body.Close()
	if resp401.StatusCode != http.StatusUnauthorized {
		t.Fatalf("expected 401 without secret, got %d", resp401.StatusCode)
	}

	// 2. With zero queued tasks, dA's local session invokes console_exec with stdin on same-owner mB.
	echoCmd := "cat"
	if runtime.GOOS == "windows" {
		echoCmd = `powershell -NoProfile -Command "[Console]::InputEncoding=[System.Text.UTF8Encoding]::new($false); [Console]::OutputEncoding=[System.Text.UTF8Encoding]::new($false); [Console]::In.ReadToEnd()"`
	}
	resB := callLocalMCPTool(t, ctx, epA, secA, c.ToolMachineCall, map[string]any{
		"machine": regB.Machine.ID,
		"tool":    c.ToolConsoleExec,
		"arguments": map[string]any{
			"command": echoCmd,
			"stdin":   "hello-local",
		},
	})
	if resB.IsError || len(resB.Content) == 0 {
		t.Fatalf("expected same-owner local machine_call to succeed, got %+v", resB)
	}
	var ce c.ConsoleExecResult
	if err := json.Unmarshal([]byte(resB.Content[0].Text), &ce); err != nil {
		t.Fatalf("decode ConsoleExecResult: %v (%s)", err, resB.Content[0].Text)
	}
	if ce.ExitCode != 0 || !strings.Contains(ce.Stdout, "hello-local") {
		t.Fatalf("unexpected console_exec result: %+v", ce)
	}

	// 3. Cross-owner machine mC without peer rule must fail with denied.
	resC := callLocalMCPTool(t, ctx, epA, secA, c.ToolMachineCall, map[string]any{
		"machine": regC.Machine.ID,
		"tool":    c.ToolConsoleExec,
		"arguments": map[string]any{
			"command": "echo nope",
		},
	})
	if !resC.IsError || len(resC.Content) == 0 || !strings.Contains(resC.Content[0].Text, "denied") {
		t.Fatalf("expected denied calling bob's machine mC, got %+v", resC)
	}
}

func callLocalMCPTool(t *testing.T, ctx context.Context, endpoint, secret, tool string, args any) c.ToolResult {
	t.Helper()
	payload, _ := json.Marshal(map[string]any{
		"jsonrpc": "2.0",
		"id":      1,
		"method":  "tools/call",
		"params": map[string]any{
			"name":      tool,
			"arguments": args,
		},
	})
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, strings.NewReader(string(payload)))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+secret)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("local MCP HTTP status = %d", resp.StatusCode)
	}
	var rpc struct {
		Result c.ToolResult `json:"result"`
		Error  *c.Error     `json:"error"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&rpc); err != nil {
		t.Fatalf("decode rpc response: %v", err)
	}
	if rpc.Error != nil {
		t.Fatalf("unexpected rpc protocol error: %+v", rpc.Error)
	}
	return rpc.Result
}
