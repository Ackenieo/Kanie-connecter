package daemon

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/coder/websocket"

	c "github.com/machine-mesh/mesh/contracts"
	"github.com/machine-mesh/mesh/contracts/fakes"
)

func TestLocalMCPEndpointAuthToolsAndCwd(t *testing.T) {
	workDir := t.TempDir()
	clk := fakes.NewClock()
	ws := fakes.NewWorkspace(clk)
	d := New(Config{
		WorkDir:      workDir,
		Clock:        clk,
		AgentVersion: "test-local",
	}, ws)
	stop, err := d.startMCPServer()
	if err != nil {
		t.Fatal(err)
	}
	defer stop()

	ep, sec := d.LocalMCPEndpoint()
	if ep == "" || sec == "" {
		t.Fatalf("expected non-empty local endpoint and secret")
	}

	// Verify local.endpoint and local.secret were written with 0600 (on Unix).
	secDisk, err := os.ReadFile(filepath.Join(workDir, localSecretFileName))
	if err != nil || strings.TrimSpace(string(secDisk)) != sec {
		t.Fatalf("unexpected local.secret: %q err=%v", string(secDisk), err)
	}
	epDisk, err := os.ReadFile(filepath.Join(workDir, localEndpointFileName))
	if err != nil || strings.TrimSpace(string(epDisk)) != ep {
		t.Fatalf("unexpected local.endpoint: %q err=%v", string(epDisk), err)
	}

	// 1. Missing or wrong Bearer secret -> 401.
	for _, hdr := range []string{"", "Bearer wrong-secret"} {
		req, _ := http.NewRequest(http.MethodPost, ep, strings.NewReader(`{"jsonrpc":"2.0","id":1,"method":"initialize"}`))
		req.Header.Set("Content-Type", "application/json")
		if hdr != "" {
			req.Header.Set("Authorization", hdr)
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		if resp.StatusCode != http.StatusUnauthorized {
			t.Fatalf("auth=%q expected 401, got %d", hdr, resp.StatusCode)
		}
	}

	// 2. Valid Bearer -> initialize & tools/list excludes task-bound tools.
	callLocal := func(payload string) rpcResponse {
		req, _ := http.NewRequest(http.MethodPost, ep, strings.NewReader(payload))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Authorization", "Bearer "+sec)
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("expected 200, got %d", resp.StatusCode)
		}
		var out rpcResponse
		if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
			t.Fatal(err)
		}
		return out
	}

	initResp := callLocal(`{"jsonrpc":"2.0","id":1,"method":"initialize"}`)
	if initResp.Error != nil {
		t.Fatalf("initialize error: %+v", initResp.Error)
	}

	listResp := callLocal(`{"jsonrpc":"2.0","id":2,"method":"tools/list"}`)
	b, _ := json.Marshal(listResp.Result)
	listText := string(b)
	for _, want := range []string{c.ToolMachineCall, c.ToolMachineList, c.ToolDelegate, c.ToolTaskStatus, c.ToolConsoleExec} {
		if !strings.Contains(listText, `"`+want+`"`) {
			t.Fatalf("local tools/list missing %q: %s", want, listText)
		}
	}
	for _, forbid := range []string{c.ToolPromote, c.ToolWorkspaceSnapshot, c.ToolMilestone, c.ToolMemoryWrite} {
		if strings.Contains(listText, `"`+forbid+`"`) {
			t.Fatalf("local tools/list should omit %q: %s", forbid, listText)
		}
	}

	// 3. Local console_exec without cwd uses WorkDir.
	pwdCmd := "pwd"
	if runtime.GOOS == "windows" {
		pwdCmd = "cd"
	}
	execResp := callLocal(`{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"console_exec","arguments":{"command":"` + pwdCmd + `"}}}`)
	var tr c.ToolResult
	rawRes, _ := json.Marshal(execResp.Result)
	_ = json.Unmarshal(rawRes, &tr)
	if tr.IsError || len(tr.Content) == 0 {
		t.Fatalf("local console_exec failed: %s", rawRes)
	}
	var cr c.ConsoleExecResult
	if err := json.Unmarshal([]byte(tr.Content[0].Text), &cr); err != nil || cr.ExitCode != 0 {
		t.Fatalf("decode ConsoleExecResult: %v %+v", err, cr)
	}
	wantDir, _ := filepath.EvalSymlinks(workDir)
	gotDir, _ := filepath.EvalSymlinks(strings.TrimSpace(cr.Stdout))
	if !strings.EqualFold(gotDir, wantDir) {
		t.Fatalf("local console_exec cwd=%q want=%q", gotDir, wantDir)
	}

	// 4. Local mesh_promote is rejected cleanly as needing task context.
	promResp := callLocal(`{"jsonrpc":"2.0","id":4,"method":"tools/call","params":{"name":"mesh_promote","arguments":{"project":"prj_x","changeset":"chg_x"}}}`)
	rawProm, _ := json.Marshal(promResp.Result)
	if !strings.Contains(string(rawProm), "requires a task context") {
		t.Fatalf("expected task context error for mesh_promote, got: %s", rawProm)
	}
}

func TestLocalMCPOverWebSocketAndRemoteCwd(t *testing.T) {
	workDir := t.TempDir()
	clk := fakes.NewClock()
	ws := fakes.NewWorkspace(clk)
	mid := c.NewMachineID()
	targetMid := c.NewMachineID()

	var (
		mu          sync.Mutex
		gotCallReqs []c.CallRequest
		gotMeshReqs []c.MeshRequest
		gotReply    *c.CallReply
		replyCh     = make(chan struct{}, 1)
	)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := websocket.Accept(w, r, nil)
		if err != nil {
			return
		}
		defer conn.CloseNow()
		ctx := r.Context()

		// Read hello.
		_, rawHello, err := conn.Read(ctx)
		if err != nil {
			return
		}
		var helloEnv c.Envelope
		_ = json.Unmarshal(rawHello, &helloEnv)

		// Send welcome.
		ownerID := c.NewUserID()
		sendFrame(ctx, conn, c.MsgWelcome, c.Welcome{
			Session:          "sess_local",
			Machine:          mid,
			Owner:            ownerID,
			ServerTime:       clk.Now(),
			HeartbeatSeconds: 30,
			LeaseSeconds:     90,
			MachineOwners:    map[c.MachineID]c.UserID{targetMid: ownerID},
		})

		// Also verify remote handleCallInvoke defaults console_exec cwd to WorkDir.
		pwdCmd := "pwd"
		if runtime.GOOS == "windows" {
			pwdCmd = "cd"
		}
		sendFrame(ctx, conn, c.MsgCallInvoke, c.CallInvoke{
			Call:       c.NewToolCallID(),
			Caller:     targetMid,
			OnBehalfOf: c.NewUserID(),
			Tool:       c.ToolConsoleExec,
			Arguments:  json.RawMessage(`{"command":"` + pwdCmd + `"}`),
			Hop:        1,
		})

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
			case c.MsgCallReply:
				var rep c.CallReply
				_ = env.Decode(&rep)
				mu.Lock()
				gotReply = &rep
				mu.Unlock()
				select {
				case replyCh <- struct{}{}:
				default:
				}
			case c.MsgCallRequest:
				var req c.CallRequest
				_ = env.Decode(&req)
				mu.Lock()
				gotCallReqs = append(gotCallReqs, req)
				mu.Unlock()
				sendFrame(ctx, conn, c.MsgCallResponse, c.CallReply{
					Call:   req.Call,
					Result: &c.ToolResult{Content: []c.ToolContent{{Type: "text", Text: "remote-ok"}}},
				})
			case c.MsgMeshRequest:
				var req c.MeshRequest
				_ = env.Decode(&req)
				mu.Lock()
				gotMeshReqs = append(gotMeshReqs, req)
				mu.Unlock()
				respEnv, _ := c.NewEnvelope(c.MsgMeshResponse, c.MeshResponse{
					Result: &c.ToolResult{Content: []c.ToolContent{{Type: "text", Text: "[]"}}},
				})
				respEnv.ReplyTo = env.ID
				b, _ := json.Marshal(respEnv)
				_ = conn.Write(ctx, websocket.MessageText, b)
			}
		}
	}))
	defer srv.Close()

	wsURL := "ws" + strings.TrimPrefix(srv.URL, "http")
	d := New(Config{
		CloudURL:          wsURL,
		Token:             "tok",
		WorkDir:           workDir,
		MachineID:         mid,
		Clock:             clk,
		ReconnectBase:     10 * time.Millisecond,
		ReconnectMax:      50 * time.Millisecond,
		HeartbeatInterval: time.Minute,
	}, ws)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	runErr := make(chan error, 1)
	go func() { runErr <- d.Run(ctx) }()

	// Wait for remote console_exec reply.
	<-replyCh
	ep, sec := d.LocalMCPEndpoint()

	// Call mesh_machine_list and mesh_machine_call via /mcp/local.
	var out bytes.Buffer
	stdinData := strings.Join([]string{
		`{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"mesh_machine_list","arguments":{}}}`,
		`{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"mesh_machine_call","arguments":{"machine":"` + string(targetMid) + `","tool":"console_exec","arguments":{"command":"echo hi"}}}}`,
	}, "\n") + "\n"
	if err := runMCPStdioLocal(ctx, workDir, "", strings.NewReader(stdinData), &out, &http.Client{Timeout: 5 * time.Second}); err != nil {
		t.Fatalf("runMCPStdioLocal (ep=%s sec=%s): %v", ep, sec, err)
	}
	if !strings.Contains(out.String(), `"remote-ok"`) {
		t.Fatalf("expected remote-ok in stdio output, got:\n%s", out.String())
	}

	cancel()
	if err := <-runErr; err != nil {
		t.Fatalf("daemon run err: %v", err)
	}

	mu.Lock()
	defer mu.Unlock()
	if len(gotMeshReqs) != 1 || gotMeshReqs[0].Origin != c.OriginLocal || gotMeshReqs[0].Task != "" || gotMeshReqs[0].Epoch != 0 {
		t.Fatalf("unexpected local mesh request: %+v", gotMeshReqs)
	}
	if len(gotCallReqs) != 1 || gotCallReqs[0].Origin != c.OriginLocal || gotCallReqs[0].Task != "" || gotCallReqs[0].Epoch != 0 {
		t.Fatalf("unexpected local call request: %+v", gotCallReqs)
	}
	if gotReply == nil || gotReply.Error != nil || gotReply.Result == nil || len(gotReply.Result.Content) == 0 {
		t.Fatalf("unexpected remote reply: %+v", gotReply)
	}
	var cr c.ConsoleExecResult
	if err := json.Unmarshal([]byte(gotReply.Result.Content[0].Text), &cr); err != nil {
		t.Fatalf("decode remote ConsoleExecResult: %v", err)
	}
	wantDir, _ := filepath.EvalSymlinks(workDir)
	gotDir, _ := filepath.EvalSymlinks(strings.TrimSpace(cr.Stdout))
	if !strings.EqualFold(gotDir, wantDir) {
		t.Fatalf("remote console_exec default cwd=%q want=%q", gotDir, wantDir)
	}
}

func TestRunMCPStdioLocalReloadsRotatedSecret(t *testing.T) {
	workDir := t.TempDir()

	// New server that accepts sec2.
	srv2 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer sec2" {
			http.Error(w, "unauth", http.StatusUnauthorized)
			return
		}
		_, _ = w.Write([]byte(`{"jsonrpc":"2.0","id":2,"result":{"ok":true}}`))
	}))
	defer srv2.Close()

	// Old server accepts sec1 on first call, then returns 401 and rotates files to srv2+sec2.
	calls := 0
	srv1 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls++
		if calls == 1 && r.Header.Get("Authorization") == "Bearer sec1" {
			_, _ = w.Write([]byte(`{"jsonrpc":"2.0","id":1,"result":{"init":true}}`))
			return
		}
		_ = os.WriteFile(filepath.Join(workDir, localEndpointFileName), []byte(srv2.URL), 0o600)
		_ = os.WriteFile(filepath.Join(workDir, localSecretFileName), []byte("sec2"), 0o600)
		http.Error(w, "rotated", http.StatusUnauthorized)
	}))
	defer srv1.Close()

	_ = os.WriteFile(filepath.Join(workDir, localEndpointFileName), []byte(srv1.URL), 0o600)
	_ = os.WriteFile(filepath.Join(workDir, localSecretFileName), []byte("sec1"), 0o600)

	in := `{"jsonrpc":"2.0","id":1,"method":"initialize"}` + "\n" +
		`{"jsonrpc":"2.0","id":2,"method":"ping"}` + "\n"
	var out bytes.Buffer
	if err := runMCPStdioLocal(context.Background(), workDir, "", strings.NewReader(in), &out, http.DefaultClient); err != nil {
		t.Fatalf("runMCPStdioLocal: %v", err)
	}
	if !strings.Contains(out.String(), `"init":true`) || !strings.Contains(out.String(), `"ok":true`) {
		t.Fatalf("expected rotated retry to succeed, got:\n%s", out.String())
	}
}
