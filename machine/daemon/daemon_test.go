package daemon

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/coder/websocket"

	c "github.com/machine-mesh/mesh/contracts"
	"github.com/machine-mesh/mesh/contracts/fakes"
	"github.com/machine-mesh/mesh/machine/provider"
)

type spyWorkspace struct {
	c.Workspace
	mu          sync.Mutex
	snapReasons []string
	forceCreate bool
	counter     int
}

func (s *spyWorkspace) Snapshot(ctx context.Context, ws c.WorkspaceID, meta c.SnapshotMeta) (c.SnapshotResult, error) {
	res, err := s.Workspace.Snapshot(ctx, ws, meta)
	s.mu.Lock()
	s.snapReasons = append(s.snapReasons, meta.Reason)
	if err == nil && s.forceCreate && !res.Created {
		s.counter++
		res.Created = true
		res.Parent = res.Changeset
		res.Changeset = c.ChangesetFromHash(strings.Repeat("a", 39) + string(rune('0'+s.counter%10)))
	}
	s.mu.Unlock()
	return res, err
}

func (s *spyWorkspace) reasons() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.snapReasons)
}

func TestDaemonMCP15ToolsAndStdio(t *testing.T) {
	clk := fakes.NewClock()
	ws := fakes.NewWorkspace(clk)
	d := New(Config{Clock: clk, AgentVersion: "test-1.0"}, ws)
	stop, err := d.startMCPServer()
	if err != nil {
		t.Fatal(err)
	}
	defer stop()

	tid := c.NewTaskID()
	proj := c.NewProjectID()
	h, err := ws.Open(context.Background(), c.OpenRequest{Project: proj, Task: tid})
	if err != nil {
		t.Fatal(err)
	}
	d.mu.Lock()
	d.tasks[tid] = &activeTask{
		task:     c.Task{ID: tid, Project: proj, CreatedBy: c.NewUserID()},
		epoch:    1,
		holder:   c.NewMachineID(),
		wsHandle: h,
		head:     h.Base,
	}
	d.mu.Unlock()

	input := strings.Join([]string{
		`{"jsonrpc":"2.0","id":1,"method":"initialize","params":{}}`,
		`{"jsonrpc":"2.0","method":"notifications/initialized"}`,
		`{"jsonrpc":"2.0","id":2,"method":"tools/list","params":{}}`,
	}, "\n") + "\n"
	_, localSec := d.LocalMCPEndpoint()
	var out bytes.Buffer
	if err := runMCPStdioWithLoader(context.Background(), func() (mcpTarget, error) {
		return mcpTarget{endpoint: d.taskMCPURL(tid), secret: localSec}, nil
	}, false, strings.NewReader(input), &out, nil); err != nil {
		t.Fatalf("runMCPStdioWithLoader: %v", err)
	}

	// Unauthenticated call to /mcp/{taskID} must be rejected with 401.
	reqNoAuth, _ := http.NewRequest(http.MethodPost, d.taskMCPURL(tid), strings.NewReader(`{"jsonrpc":"2.0","id":1,"method":"ping"}`))
	reqNoAuth.Header.Set("Content-Type", "application/json")
	respNoAuth, err := http.DefaultClient.Do(reqNoAuth)
	if err != nil {
		t.Fatalf("unauthenticated /mcp/{taskID} request: %v", err)
	}
	respNoAuth.Body.Close()
	if respNoAuth.StatusCode != http.StatusUnauthorized {
		t.Fatalf("expected 401 on unauthenticated /mcp/{taskID}, got %d", respNoAuth.StatusCode)
	}

	lines := strings.Split(strings.TrimSpace(out.String()), "\n")
	if len(lines) != 2 {
		t.Fatalf("expected 2 RPC responses (notification skipped), got %d: %q", len(lines), out.String())
	}
	var listResp struct {
		Result struct {
			Tools []c.ToolSpec `json:"tools"`
		} `json:"result"`
	}
	if err := json.Unmarshal([]byte(lines[1]), &listResp); err != nil {
		t.Fatalf("decode tools/list: %v", err)
	}
	if len(listResp.Result.Tools) != len(c.ToolSpecs) || len(listResp.Result.Tools) < 19 {
		t.Fatalf("expected %d (>=19) MCP tools, got %d", len(c.ToolSpecs), len(listResp.Result.Tools))
	}
}

func TestDaemonAutoSnapshotAfterConsoleExecAndCallInvoke(t *testing.T) {
	clk := fakes.NewClock()
	baseWS := fakes.NewWorkspace(clk)
	spyWS := &spyWorkspace{Workspace: baseWS, forceCreate: true}

	uid := c.NewUserID()
	mid := c.NewMachineID()
	pid := c.NewProjectID()
	tid := c.NewTaskID()

	promptJSON, _ := json.Marshal(map[string]any{
		"steps": []map[string]any{
			{
				"type": "mcp",
				"tool": c.ToolConsoleExec,
				"arguments": map[string]any{
					"command": "echo mcp-exec-ok",
				},
			},
		},
		"summary": "completed mcp console_exec",
	})

	var (
		mu          sync.Mutex
		sawStart    bool
		sawSnapshot bool
		sawResult   *c.TaskResultMsg
		callReplies = make(chan c.CallReply, 4)
		doneCh      = make(chan struct{})
	)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer test-tok" {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		conn, err := websocket.Accept(w, r, nil)
		if err != nil {
			return
		}
		defer conn.CloseNow()
		ctx := r.Context()

		_, data, err := conn.Read(ctx)
		if err != nil {
			return
		}
		var helloEnv c.Envelope
		_ = json.Unmarshal(data, &helloEnv)
		if helloEnv.Type != c.MsgHello {
			t.Errorf("expected MsgHello, got %s", helloEnv.Type)
			return
		}

		// Send Welcome with PendingOffers + invoke remote CallInvoke concurrently.
		peerCaller := c.NewMachineID()
		sendFrame(ctx, conn, c.MsgWelcome, c.Welcome{
			Session:          "sess_1",
			Machine:          mid,
			Owner:            uid,
			HeartbeatSeconds: 60,
			LeaseSeconds:     60,
			PendingOffers:    []c.TaskOffer{{Task: tid, Project: pid, Summary: "run"}},
			MachineOwners:    map[c.MachineID]c.UserID{peerCaller: uid},
		})
		execArgs, _ := json.Marshal(c.ConsoleExecArgs{Command: "echo peer-ok"})
		sendFrame(ctx, conn, c.MsgCallInvoke, c.CallInvoke{
			Call: c.NewToolCallID(), Caller: peerCaller, OnBehalfOf: uid,
			Task: tid, Tool: c.ToolConsoleExec, Arguments: execArgs, Hop: 1,
		})
		// Disallowed non-local tool invoke must be rejected.
		sendFrame(ctx, conn, c.MsgCallInvoke, c.CallInvoke{
			Call: c.NewToolCallID(), Caller: peerCaller, OnBehalfOf: uid,
			Task: tid, Tool: c.ToolPromote, Arguments: json.RawMessage(`{}`), Hop: 1,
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
			case c.MsgTaskClaim:
				sendFrame(ctx, conn, c.MsgTaskClaimed, c.TaskClaimed{
					Granted: true,
					Task: &c.Task{
						ID: tid, CreatedBy: uid, Project: pid,
						Prompt: string(promptJSON), State: c.TaskLeased,
					},
					Lease: &c.Lease{Holder: mid, Epoch: 1, ExpiresAt: clk.Now().Add(time.Minute)},
				})
			case c.MsgTaskStart:
				mu.Lock()
				sawStart = true
				mu.Unlock()
			case c.MsgTaskEvent:
				var ev c.TaskEvent
				_ = env.Decode(&ev)
				if ev.Kind == c.EventSnapshot {
					mu.Lock()
					sawSnapshot = true
					mu.Unlock()
				}
			case c.MsgTaskResult:
				var res c.TaskResultMsg
				_ = env.Decode(&res)
				mu.Lock()
				sawResult = &res
				mu.Unlock()
				close(doneCh)
			case c.MsgCallReply:
				var rep c.CallReply
				_ = env.Decode(&rep)
				callReplies <- rep
			}
		}
	}))
	defer srv.Close()

	wsURL := "ws" + strings.TrimPrefix(srv.URL, "http")
	d := New(Config{
		CloudURL:          wsURL,
		Token:             "test-tok",
		Provider:          "script",
		Clock:             clk,
		ReconnectBase:     20 * time.Millisecond,
		ReconnectMax:      50 * time.Millisecond,
		HeartbeatInterval: time.Minute,
	}, spyWS)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	runErr := make(chan error, 1)
	go func() { runErr <- d.Run(ctx) }()

	<-doneCh
	rep1 := <-callReplies
	rep2 := <-callReplies
	cancel()
	if err := <-runErr; err != nil {
		t.Fatalf("daemon Run exit err: %v", err)
	}

	mu.Lock()
	defer mu.Unlock()
	if !sawStart || !sawSnapshot || sawResult == nil || sawResult.State != c.TaskSucceeded {
		t.Fatalf("unexpected task flow: start=%v snap=%v res=%+v", sawStart, sawSnapshot, sawResult)
	}
	if !slices.Contains(spyWS.reasons(), "auto: console_exec") {
		t.Fatalf("expected auto: console_exec snapshot, got %v", spyWS.reasons())
	}

	// Verify CallInvoke replies (one succeeded, one CodeDenied for non-local tool).
	var gotOK, gotDenied bool
	for _, rep := range []c.CallReply{rep1, rep2} {
		if rep.Error != nil && rep.Error.Code == c.CodeDenied {
			gotDenied = true
		}
		if rep.Error == nil && rep.Result != nil && strings.Contains(rep.Result.Content[0].Text, "peer-ok") {
			gotOK = true
		}
	}
	if !gotOK || !gotDenied {
		t.Fatalf("expected one peer-ok and one CodeDenied reply, got %+v and %+v", rep1, rep2)
	}
}

type blockingProvider struct {
	cancelled atomic.Bool
	started   chan struct{}
}

func (p *blockingProvider) Name() string { return "script" }
func (p *blockingProvider) Spawn(_ context.Context, _ provider.SpawnSpec) (provider.Session, error) {
	select {
	case <-p.started:
	default:
		close(p.started)
	}
	return &blockingSession{cancelled: &p.cancelled, events: make(chan provider.Event), done: make(chan struct{})}, nil
}

type blockingSession struct {
	cancelled *atomic.Bool
	events    chan provider.Event
	done      chan struct{}
	once      sync.Once
}

func (s *blockingSession) ID() string                    { return "agt_test" }
func (s *blockingSession) Events() <-chan provider.Event { return s.events }
func (s *blockingSession) Cancel(_ context.Context) error {
	s.once.Do(func() {
		s.cancelled.Store(true)
		close(s.events)
		close(s.done)
	})
	return nil
}

func TestDaemonReconnectAbandonAndMsgKill(t *testing.T) {
	clk := fakes.NewClock()
	ws := fakes.NewWorkspace(clk)
	bp := &blockingProvider{started: make(chan struct{})}

	uid := c.NewUserID()
	mid := c.NewMachineID()
	pid := c.NewProjectID()
	tid := c.NewTaskID()

	var connCount atomic.Int32
	reconnectedWithRunning := make(chan bool, 1)
	taskCancelled := make(chan struct{})

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := websocket.Accept(w, r, nil)
		if err != nil {
			return
		}
		defer conn.CloseNow()
		ctx := r.Context()
		n := connCount.Add(1)

		_, data, err := conn.Read(ctx)
		if err != nil {
			return
		}
		var helloEnv c.Envelope
		_ = json.Unmarshal(data, &helloEnv)
		var hello c.Hello
		_ = helloEnv.Decode(&hello)

		if n == 1 {
			sendFrame(ctx, conn, c.MsgWelcome, c.Welcome{
				Session: "s1", HeartbeatSeconds: 60, LeaseSeconds: 60,
				PendingOffers: []c.TaskOffer{{Task: tid, Project: pid}},
			})
			for {
				_, raw, err := conn.Read(ctx)
				if err != nil {
					return
				}
				var env c.Envelope
				_ = json.Unmarshal(raw, &env)
				if env.Type == c.MsgTaskClaim {
					sendFrame(ctx, conn, c.MsgTaskClaimed, c.TaskClaimed{
						Granted: true,
						Task:    &c.Task{ID: tid, CreatedBy: uid, Project: pid, Prompt: "wait", State: c.TaskLeased},
						Lease:   &c.Lease{Holder: mid, Epoch: 1, ExpiresAt: clk.Now().Add(time.Minute)},
					})
				}
				if env.Type == c.MsgTaskStart {
					<-bp.started
					_ = conn.CloseNow()
					return
				}
			}
		}

		// Second connection: expect Hello.Running contains tid, then send Abandon + MsgKill.
		hasRunning := len(hello.Running) == 1 && hello.Running[0].Task == tid && hello.Running[0].Epoch == 1
		reconnectedWithRunning <- hasRunning
		sendFrame(ctx, conn, c.MsgWelcome, c.Welcome{
			Session: "s2", HeartbeatSeconds: 60, LeaseSeconds: 60,
			Abandon: []c.TaskID{tid},
		})
		for {
			_, raw, err := conn.Read(ctx)
			if err != nil {
				return
			}
			var env c.Envelope
			_ = json.Unmarshal(raw, &env)
			if env.Type == c.MsgTaskResult {
				var res c.TaskResultMsg
				_ = env.Decode(&res)
				if res.State == c.TaskCancelled {
					close(taskCancelled)
					sendFrame(ctx, conn, c.MsgKill, c.Kill{Reason: "revoked"})
					return
				}
			}
		}
	}))
	defer srv.Close()

	wsURL := "ws" + strings.TrimPrefix(srv.URL, "http")
	d := New(Config{
		CloudURL:          wsURL,
		Token:             "tok",
		ProviderImpl:      bp,
		Clock:             clk,
		ReconnectBase:     10 * time.Millisecond,
		ReconnectMax:      20 * time.Millisecond,
		HeartbeatInterval: time.Minute,
	}, ws)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	runErr := make(chan error, 1)
	go func() { runErr <- d.Run(ctx) }()

	if !<-reconnectedWithRunning {
		t.Fatal("expected Hello.Running to report active task on reconnect")
	}
	<-taskCancelled
	if !bp.cancelled.Load() {
		t.Fatal("expected blockingProvider session to be cancelled on Abandon")
	}
	err := <-runErr
	if !c.IsCode(err, c.CodeDenied) {
		t.Fatalf("expected CodeDenied on MsgKill, got %v", err)
	}
}

func TestDaemonWorkspaceRestoreSnapshotsFirstAndMeshTools(t *testing.T) {
	clk := fakes.NewClock()
	baseWS := fakes.NewWorkspace(clk)
	spyWS := &spyWorkspace{Workspace: baseWS}

	uid := c.NewUserID()
	mid := c.NewMachineID()
	pid := c.NewProjectID()
	tid := c.NewTaskID()
	welcomed := make(chan struct{})

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := websocket.Accept(w, r, nil)
		if err != nil {
			return
		}
		defer conn.CloseNow()
		ctx := r.Context()
		for {
			_, raw, err := conn.Read(ctx)
			if err != nil {
				return
			}
			var env c.Envelope
			_ = json.Unmarshal(raw, &env)
			switch env.Type {
			case c.MsgHello:
				sendFrame(ctx, conn, c.MsgWelcome, c.Welcome{Session: "s", HeartbeatSeconds: 60})
				select {
				case <-welcomed:
				default:
					close(welcomed)
				}
			case c.MsgMeshRequest:
				var mreq c.MeshRequest
				_ = env.Decode(&mreq)
				replyEnv, _ := c.NewEnvelope(c.MsgMeshResponse, c.MeshResponse{
					Result: &c.ToolResult{Content: []c.ToolContent{{Type: "text", Text: "mesh:" + mreq.Tool}}},
				})
				replyEnv.ReplyTo = env.ID
				b, _ := json.Marshal(replyEnv)
				_ = conn.Write(ctx, websocket.MessageText, b)
			}
		}
	}))
	defer srv.Close()

	wsURL := "ws" + strings.TrimPrefix(srv.URL, "http")
	d := New(Config{
		CloudURL:          wsURL,
		Token:             "tok",
		Provider:          "script",
		Clock:             clk,
		ReconnectBase:     10 * time.Millisecond,
		ReconnectMax:      20 * time.Millisecond,
		HeartbeatInterval: time.Minute,
	}, spyWS)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	go func() { _ = d.Run(ctx) }()

	<-welcomed

	h, err := baseWS.Open(ctx, c.OpenRequest{Project: pid, Task: tid, Machine: mid, User: uid})
	if err != nil {
		t.Fatal(err)
	}
	_ = baseWS.WriteFile(h.ID, "a.txt", "v1")
	snap1, _ := baseWS.Snapshot(ctx, h.ID, c.SnapshotMeta{Reason: "v1"})
	_ = baseWS.WriteFile(h.ID, "a.txt", "v2-unsaved")

	at := &activeTask{
		task: c.Task{ID: tid, Project: pid, CreatedBy: uid}, epoch: 1, holder: mid, wsHandle: h, head: snap1.Changeset,
	}

	// workspace_restore must snapshot unsaved state BEFORE restoring.
	restoreArgs, _ := json.Marshal(c.WorkspaceRestoreArgs{Changeset: snap1.Changeset})
	if _, err := d.execTaskTool(ctx, at, c.RoleTeamLead, c.ToolWorkspaceRestore, restoreArgs); err != nil {
		t.Fatalf("workspace_restore: %v", err)
	}
	if !slices.Contains(spyWS.reasons(), "auto: pre-restore") {
		t.Fatalf("expected pre-restore snapshot, got %v", spyWS.reasons())
	}
	content, _ := baseWS.ReadFile(h.ID, "a.txt")
	if content != "v1" {
		t.Fatalf("expected restored content v1, got %q", content)
	}

	// Verify all mesh_* tools proxy over MsgMeshRequest.
	for _, tool := range []string{c.ToolMachineList, c.ToolDelegate, c.ToolTaskStatus, c.ToolMilestone, c.ToolPromote, c.ToolMemoryWrite} {
		res, err := d.execTaskTool(ctx, at, c.RoleTeamLead, tool, json.RawMessage(`{}`))
		if err != nil || len(res.Content) == 0 || res.Content[0].Text != "mesh:"+tool {
			t.Fatalf("mesh tool %s failed: res=%+v err=%v", tool, res, err)
		}
	}
}

func TestDaemonTransferSandboxBlocksSecretsAndGit(t *testing.T) {
	wd := t.TempDir()
	d := New(Config{WorkDir: wd}, fakes.NewWorkspace(fakes.NewClock()))

	for _, secretName := range []string{"machine.json", "mesh.key", "p2p_identity.pem", "local.secret", "peers.json", "agent.json", "cache/prj.git/config", "sub/.git/config"} {
		full := filepath.Join(wd, filepath.FromSlash(secretName))
		_ = os.MkdirAll(filepath.Dir(full), 0o700)
		_ = os.WriteFile(full, []byte("secret"), 0o600)
		if _, err := d.resolveTransferPath(secretName, nil); !c.IsCode(err, c.CodeDenied) {
			t.Fatalf("expected CodeDenied for daemon secret/git path %q, got %v", secretName, err)
		}
	}

	okFile := filepath.Join(wd, "output.txt")
	if err := os.WriteFile(okFile, []byte("ok"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := d.resolveTransferPath("output.txt", nil); err != nil {
		t.Fatalf("expected regular workspace file allowed, got %v", err)
	}

	// Transitive cross-machine calls from hop>0 subagents must be denied.
	if _, err := d.execTaskToolWithHop(context.Background(), nil, c.RoleSubagent, 1, c.ToolMachineCall, json.RawMessage(`{"machine":"mch_1","tool":"console_exec","arguments":{}}`)); !c.IsCode(err, c.CodeDenied) {
		t.Fatalf("expected CodeDenied for hop>0 mesh_machine_call, got %v", err)
	}
}

func sendFrame(ctx context.Context, conn *websocket.Conn, typ c.MsgType, payload any) {
	env, _ := c.NewEnvelope(typ, payload)
	b, _ := json.Marshal(env)
	_ = conn.Write(ctx, websocket.MessageText, b)
}
