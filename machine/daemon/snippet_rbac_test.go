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
	"testing"
	"time"

	c "github.com/machine-mesh/mesh/contracts"
	"github.com/machine-mesh/mesh/contracts/fakes"
	"github.com/machine-mesh/mesh/machine/provider"
	"github.com/machine-mesh/mesh/machine/wsclient"
)

func TestDetectStdioCallerRoleEnvMarkers(t *testing.T) {
	keys := []string{"MESH_AGENT_ROLE", "ANTIGRAVITY_PARENT_CONVERSATION_ID", "CLAUDE_CODE_SUBAGENT", "CODEX_SUBAGENT"}
	for _, k := range keys {
		t.Setenv(k, "")
	}
	if got := detectStdioCallerRole(); got != "" {
		t.Fatalf("clean env should yield empty role, got %q", got)
	}
	t.Setenv("ANTIGRAVITY_PARENT_CONVERSATION_ID", "conv-parent")
	if got := detectStdioCallerRole(); got != c.RoleSubagent {
		t.Fatalf("expected RoleSubagent for ANTIGRAVITY_PARENT_CONVERSATION_ID, got %q", got)
	}
	t.Setenv("ANTIGRAVITY_PARENT_CONVERSATION_ID", "")
	t.Setenv("CLAUDE_CODE_SUBAGENT", "1")
	if got := detectStdioCallerRole(); got != c.RoleSubagent {
		t.Fatalf("expected RoleSubagent for CLAUDE_CODE_SUBAGENT, got %q", got)
	}
	t.Setenv("CLAUDE_CODE_SUBAGENT", "")
	t.Setenv("CODEX_SUBAGENT", "true")
	if got := detectStdioCallerRole(); got != c.RoleSubagent {
		t.Fatalf("expected RoleSubagent for CODEX_SUBAGENT, got %q", got)
	}
	t.Setenv("CODEX_SUBAGENT", "")
	t.Setenv("MESH_AGENT_ROLE", "team_lead")
	if got := detectStdioCallerRole(); got != "" {
		t.Fatalf("self-declared team_lead env must not produce header, got %q", got)
	}
	t.Setenv("MESH_AGENT_ROLE", "hook_worker")
	if got := detectStdioCallerRole(); got != c.RoleHookWorker {
		t.Fatalf("expected RoleHookWorker downgrade, got %q", got)
	}
}

func TestDaemonTeamLeadMemoryRBACAndFiltering(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	tmp := t.TempDir()
	clProj := filepath.Join(tmp, "claude", "proj")
	if err := os.MkdirAll(clProj, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(clProj, "s-rbac.jsonl"), []byte(`{"type":"user","uuid":"1","sessionId":"s-rbac","timestamp":"2026-12-15T10:00:00Z","message":{"role":"user","content":"init"}}`+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	clk := fakes.NewClock()
	holdCh := make(chan struct{})
	defer close(holdCh)
	blockingProv := &rbacHoldProvider{hold: holdCh}
	d := New(Config{
		WorkDir:      t.TempDir(),
		Provider:     "script",
		ProviderImpl: blockingProv,
		Clock:        clk,
		HistoryPaths: provider.HistoryPaths{
			ClaudeProjectsDir: filepath.Join(tmp, "claude"),
			WorkDir:           tmp,
			Now:               func() time.Time { return clk.Now() },
		},
	}, wsclient.NewInMemory(clk))
	stop, err := d.startMCPServer()
	if err != nil {
		t.Fatal(err)
	}
	defer stop()

	// Seed active tasks for Option B task RBAC checks + local spawned subagent.
	topTask := &activeTask{task: c.Task{ID: c.NewTaskID(), Depth: 0, Source: c.SourceUser, Project: "p1"}}
	delTask := &activeTask{task: c.Task{ID: c.NewTaskID(), Depth: 1, Source: c.SourceDelegate, Project: "p1"}}
	hookTask := &activeTask{task: c.Task{ID: c.NewTaskID(), Depth: 0, Source: c.SourceHookWorker, Project: "p1"}}
	d.mu.Lock()
	d.tasks[topTask.task.ID] = topTask
	d.tasks[delTask.task.ID] = delTask
	d.tasks[hookTask.task.ID] = hookTask
	d.mu.Unlock()

	subSess, err := d.spawnSubAgent(ctx, nil, c.RoleTeamLead, 0, c.AgentSpawnArgs{
		Provider: "script",
		Prompt:   `{"steps":[{"type":"text","text":"hi"}]}`,
	})
	if err != nil {
		t.Fatalf("spawnSubAgent: %v", err)
	}
	subURL := d.SubagentMCPEndpoint(subSess.SessionID)
	if subURL == "" {
		t.Fatal("expected SubagentMCPEndpoint")
	}

	localURL, localSec := d.LocalMCPEndpoint()
	doRPC := func(endpoint, secret, callerHdr, method string, params any) rpcResponse {
		t.Helper()
		rawParams, _ := json.Marshal(params)
		body, _ := json.Marshal(rpcRequest{JSONRPC: "2.0", ID: json.RawMessage(`1`), Method: method, Params: rawParams})
		req := httptest.NewRequest(http.MethodPost, endpoint, bytes.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		if secret != "" {
			req.Header.Set("Authorization", "Bearer "+secret)
		}
		if callerHdr != "" {
			req.Header.Set("X-Mesh-Caller-Role", callerHdr)
		}
		rr, err := http.DefaultClient.Do(mustRealRequest(t, endpoint, body, secret, callerHdr))
		if err != nil {
			t.Fatal(err)
		}
		defer rr.Body.Close()
		var out rpcResponse
		if err := json.NewDecoder(rr.Body).Decode(&out); err != nil {
			t.Fatal(err)
		}
		_ = req
		return out
	}

	listToolNames := func(endpoint, secret, callerHdr string) []string {
		resp := doRPC(endpoint, secret, callerHdr, "tools/list", struct{}{})
		raw, _ := json.Marshal(resp.Result)
		var decoded struct {
			Tools []c.ToolSpec `json:"tools"`
		}
		_ = json.Unmarshal(raw, &decoded)
		names := make([]string, 0, len(decoded.Tools))
		for _, ts := range decoded.Tools {
			names = append(names, ts.Name)
		}
		return names
	}

	hasTeamLeadTool := func(names []string) bool {
		return slices.Contains(names, c.ToolSnippetPut) || slices.Contains(names, c.ToolSessionHistoryList)
	}

	// 1. Local main session sees all team-lead tools and can list history.
	if names := listToolNames(localURL, localSec, ""); !slices.Contains(names, c.ToolSnippetPut) || !slices.Contains(names, c.ToolSessionHistoryList) {
		t.Fatalf("local lead missing team-lead tools: %v", names)
	}
	histRes := doRPC(localURL, localSec, "", "tools/call", map[string]any{
		"name":      c.ToolSessionHistoryList,
		"arguments": map[string]any{"client": "claude"},
	})
	rawRes, _ := json.Marshal(histRes.Result)
	if !strings.Contains(string(rawRes), "s-rbac") {
		t.Fatalf("expected session_history_list to return s-rbac, got %s", rawRes)
	}

	// 2. Local endpoint downgraded by X-Mesh-Caller-Role: subagent hides tools and denies call.
	if names := listToolNames(localURL, localSec, "subagent"); hasTeamLeadTool(names) {
		t.Fatalf("downgraded local subagent should not see team-lead tools: %v", names)
	}
	deniedLocal := doRPC(localURL, localSec, "subagent", "tools/call", map[string]any{
		"name":      c.ToolSessionHistoryList,
		"arguments": map[string]any{"client": "claude"},
	})
	rawDen, _ := json.Marshal(deniedLocal.Result)
	if !strings.Contains(string(rawDen), string(c.CodeDenied)) {
		t.Fatalf("expected denied error on downgraded local call, got %s", rawDen)
	}

	// 3. Dedicated /mcp/subagent/{id} route hides & denies even if caller claims team_lead header.
	if names := listToolNames(subURL, localSec, "team_lead"); hasTeamLeadTool(names) {
		t.Fatalf("subagent route must hide team-lead tools: %v", names)
	}
	deniedSub := doRPC(subURL, localSec, "team_lead", "tools/call", map[string]any{
		"name":      c.ToolSnippetGet,
		"arguments": map[string]any{"label": "x"},
	})
	rawSubDen, _ := json.Marshal(deniedSub.Result)
	if !strings.Contains(string(rawSubDen), string(c.CodeDenied)) {
		t.Fatalf("expected denied on subagent route, got %s", rawSubDen)
	}

	// 4. Option B task endpoints: Depth=0 SourceUser allowed; Depth=1 delegate and hook_worker denied.
	if names := listToolNames(d.taskMCPURL(topTask.task.ID), localSec, ""); !slices.Contains(names, c.ToolSnippetPut) {
		t.Fatalf("top-level user task should see team-lead tools: %v", names)
	}
	if names := listToolNames(d.taskMCPURL(delTask.task.ID), localSec, "team_lead"); hasTeamLeadTool(names) {
		t.Fatalf("delegated task must not see team-lead tools: %v", names)
	}
	if names := listToolNames(d.taskMCPURL(hookTask.task.ID), localSec, "team_lead"); hasTeamLeadTool(names) {
		t.Fatalf("hook_worker task must not see team-lead tools: %v", names)
	}
}

func mustRealRequest(t *testing.T, url string, body []byte, secret, callerHdr string) *http.Request {
	t.Helper()
	req, err := http.NewRequest(http.MethodPost, url, bytes.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/json")
	if secret != "" {
		req.Header.Set("Authorization", "Bearer "+secret)
	}
	if callerHdr != "" {
		req.Header.Set("X-Mesh-Caller-Role", callerHdr)
	}
	return req
}

type rbacHoldProvider struct {
	hold chan struct{}
}

func (p *rbacHoldProvider) Name() string { return "script" }

func (p *rbacHoldProvider) Spawn(ctx context.Context, _ provider.SpawnSpec) (provider.Session, error) {
	ev := make(chan provider.Event, 2)
	done := make(chan struct{})
	go func() {
		defer close(done)
		defer close(ev)
		select {
		case <-p.hold:
		case <-ctx.Done():
		}
		ev <- provider.Event{Kind: "exit", ExitCode: 0}
	}()
	return &rbacHoldSession{id: string(c.NewAgentID()), events: ev, done: done}, nil
}

type rbacHoldSession struct {
	id     string
	events chan provider.Event
	done   chan struct{}
}

func (s *rbacHoldSession) ID() string                    { return s.id }
func (s *rbacHoldSession) Events() <-chan provider.Event { return s.events }
func (s *rbacHoldSession) Cancel(context.Context) error {
	<-s.done
	return nil
}
