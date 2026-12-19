package e2e_test

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	c "github.com/machine-mesh/mesh/contracts"
	"github.com/machine-mesh/mesh/machine/daemon"
	"github.com/machine-mesh/mesh/machine/provider"
	"github.com/machine-mesh/mesh/machine/wsclient"
)

type snippetSpyProvider struct {
	mu       sync.Mutex
	prompts  []string
	envs     []map[string]string
	mcpCalls []string
}

func (p *snippetSpyProvider) Name() string { return "script" }

func (p *snippetSpyProvider) Spawn(ctx context.Context, spec provider.SpawnSpec) (provider.Session, error) {
	p.mu.Lock()
	p.prompts = append(p.prompts, spec.Prompt)
	envCopy := map[string]string{}
	for k, v := range spec.Env {
		envCopy[k] = v
	}
	p.envs = append(p.envs, envCopy)
	p.mu.Unlock()
	return provider.NewScript().Spawn(ctx, provider.SpawnSpec{
		Task:          spec.Task,
		Prompt:        `{"steps":[{"type":"text","text":"child-ok"}]}`,
		WorkspaceRoot: spec.WorkspaceRoot,
		MCPServers:    spec.MCPServers,
		Env:           spec.Env,
	})
}

func TestSnippetMemoryHistoryForkAndTeamLeadRBACE2E(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 25*time.Second)
	defer cancel()

	stack := newRealStack(t)
	alice := runMeshctlJSON[c.User](t, stack.httpSrv.URL, stack.adminToken, "user", "create", "--name", "alice-snp", "--role", "member")
	bob := runMeshctlJSON[c.User](t, stack.httpSrv.URL, stack.adminToken, "user", "create", "--name", "bob-snp", "--role", "member")

	regA := runMeshctlJSON[c.RegisterMachineResponse](t, stack.httpSrv.URL, stack.adminToken, "machine", "register", "--name", "lead-pc", "--owner", string(alice.ID))
	regA2 := runMeshctlJSON[c.RegisterMachineResponse](t, stack.httpSrv.URL, stack.adminToken, "machine", "register", "--name", "worker-pc", "--owner", string(alice.ID))
	regB := runMeshctlJSON[c.RegisterMachineResponse](t, stack.httpSrv.URL, stack.adminToken, "machine", "register", "--name", "bob-pc", "--owner", string(bob.ID))

	histTmp := t.TempDir()
	clProj := filepath.Join(histTmp, "claude", "proj")
	if err := os.MkdirAll(clProj, 0o700); err != nil {
		t.Fatal(err)
	}
	srcJSONL := filepath.Join(clProj, "orig-session.jsonl")
	if err := os.WriteFile(srcJSONL, []byte(`{"type":"user","uuid":"u1","sessionId":"orig-session","timestamp":"2026-12-15T10:00:00Z","message":{"role":"user","content":"initial design"}}`+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	spyA := &snippetSpyProvider{}
	dCtx, dCancel := context.WithCancel(ctx)
	dA := daemon.New(daemon.Config{
		CloudURL:          stack.wsURL(),
		Token:             regA.Token,
		WorkDir:           t.TempDir(),
		Provider:          "script",
		ProviderImpl:      spyA,
		Clock:             stack.clk,
		HeartbeatInterval: 5 * time.Minute,
		HistoryPaths: provider.HistoryPaths{
			ClaudeProjectsDir: filepath.Join(histTmp, "claude"),
			WorkDir:           histTmp,
			Now:               func() time.Time { return stack.clk.Now() },
		},
	}, wsclient.NewInMemory(stack.clk))
	dA2 := daemon.New(daemon.Config{
		CloudURL:          stack.wsURL(),
		Token:             regA2.Token,
		WorkDir:           t.TempDir(),
		Provider:          "script",
		Clock:             stack.clk,
		HeartbeatInterval: 5 * time.Minute,
	}, wsclient.NewInMemory(stack.clk))
	dB := daemon.New(daemon.Config{
		CloudURL:          stack.wsURL(),
		Token:             regB.Token,
		WorkDir:           t.TempDir(),
		Provider:          "script",
		Clock:             stack.clk,
		HeartbeatInterval: 5 * time.Minute,
	}, wsclient.NewInMemory(stack.clk))

	errChs := make([]chan error, 3)
	for i, d := range []*daemon.Daemon{dA, dA2, dB} {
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

	waitUntil(t, 5*time.Second, "all 3 snippet daemons online with local MCP", func() bool {
		epA, secA := dA.LocalMCPEndpoint()
		epB, secB := dB.LocalMCPEndpoint()
		if epA == "" || secA == "" || epB == "" || secB == "" {
			return false
		}
		list := runMeshctlJSON[c.ListMachinesResponse](t, stack.httpSrv.URL, stack.adminToken, "machine", "list")
		on := map[c.MachineID]bool{}
		for _, m := range list.Machines {
			on[m.ID] = m.Online
		}
		return on[regA.Machine.ID] && on[regA2.Machine.ID] && on[regB.Machine.ID]
	})

	epA, secA := dA.LocalMCPEndpoint()
	epB, secB := dB.LocalMCPEndpoint()

	// 1. Alice Team Lead puts a short-term snippet and verifies Bob cannot read it.
	putRes := callLocalMCPTool(t, ctx, epA, secA, c.ToolSnippetPut, map[string]any{
		"label":       "arch-brief",
		"title":       "Repo Architecture",
		"summary":     "Cloud monolith + edge daemons",
		"content":     "Module boundaries: contracts -> cloud/* & machine/*",
		"tags":        []string{"arch"},
		"ttl_minutes": 15,
	})
	if putRes.IsError {
		t.Fatalf("alice mesh_snippet_put failed: %+v", putRes)
	}

	bobGet := callLocalMCPTool(t, ctx, epB, secB, c.ToolSnippetGet, map[string]any{"label": "arch-brief"})
	if !bobGet.IsError {
		t.Fatalf("bob must not read alice snippet: %+v", bobGet)
	}

	// 2. Alice injects snippet via session_history_inject (default fork mode) into Claude session.
	injRes := callLocalMCPTool(t, ctx, epA, secA, c.ToolSessionHistoryInject, map[string]any{
		"client":         "claude",
		"session_id":     "orig-session",
		"snippet_labels": []string{"arch-brief"},
	})
	if injRes.IsError {
		t.Fatalf("session_history_inject failed: %+v", injRes)
	}
	var injOut provider.HistoryInjectResult
	if err := json.Unmarshal([]byte(injRes.Content[0].Text), &injOut); err != nil {
		t.Fatal(err)
	}
	if injOut.Mode != "fork" || injOut.NewSessionID == "orig-session" || injOut.FilePath == "" {
		t.Fatalf("expected fork result, got %+v", injOut)
	}
	forkBytes, err := os.ReadFile(injOut.FilePath)
	if err != nil || !strings.Contains(string(forkBytes), "Module boundaries: contracts") {
		t.Fatalf("forked file missing snippet content: err=%v content=%s", err, forkBytes)
	}

	// 3. Alice Team Lead spawns a local subagent with snippet_labels -> auto-injected prompt + subagent MCP denied.
	spRes := callLocalMCPTool(t, ctx, epA, secA, c.ToolAgentSpawn, map[string]any{
		"provider":       "script",
		"prompt":         "implement change",
		"snippet_labels": []string{"arch-brief"},
	})
	if spRes.IsError {
		t.Fatalf("agent_spawn with snippet_labels failed: %+v", spRes)
	}
	spyA.mu.Lock()
	if len(spyA.prompts) != 1 || !strings.Contains(spyA.prompts[0], "Module boundaries: contracts") || spyA.envs[0]["MESH_AGENT_ROLE"] != string(c.RoleSubagent) {
		spyA.mu.Unlock()
		t.Fatalf("subagent missing injected snippet or role env: prompts=%+v envs=%+v", spyA.prompts, spyA.envs)
	}
	spyA.mu.Unlock()

	// 4. Alice Team Lead delegates a task with snippet_labels -> child gets snippet in prompt and has SourceDelegate.
	delRes := callLocalMCPTool(t, ctx, epA, secA, c.ToolDelegate, map[string]any{
		"prompt":         "finish edge worker",
		"machine":        regA2.Machine.ID,
		"base_changeset": "",
		"snippet_labels": []string{"arch-brief"},
	})
	if delRes.IsError {
		t.Fatalf("mesh_delegate with snippet_labels failed: %+v", delRes)
	}
	var delOut struct {
		ID c.TaskID `json:"id"`
	}
	_ = json.Unmarshal([]byte(delRes.Content[0].Text), &delOut)
	childTask, err := stack.tasks.Get(ctx, delOut.ID)
	if err != nil {
		t.Fatal(err)
	}
	if childTask.Source != c.SourceDelegate || !strings.Contains(childTask.Prompt, "Module boundaries: contracts") {
		t.Fatalf("delegated child missing SourceDelegate or injected snippet: %+v", childTask)
	}

	// Wait for delegated child task to finish cleanly or transition -> then test Option B on Router directly:
	// hook_worker task must be denied team-lead snippet & remote history calls and emit AuditAuthDenied.
	hookTask, err := stack.tasks.Submit(ctx, c.SubmitRequest{
		CreatedBy:     alice.ID,
		Project:       "proj_hook",
		Prompt:        "hook step",
		Source:        c.SourceHookWorker,
		TargetMachine: regA.Machine.ID,
	})
	if err != nil {
		t.Fatal(err)
	}
	leasedHook, err := stack.tasks.Claim(ctx, regA.Machine.ID, hookTask.ID)
	if err != nil {
		t.Fatal(err)
	}
	_, err = stack.router.Call(ctx, regA.Machine.ID, c.CallRequest{
		Call:     c.NewToolCallID(),
		Origin:   c.OriginTask,
		Role:     c.RoleTeamLead, // attempted escalation must be ignored
		Task:     hookTask.ID,
		Epoch:    leasedHook.Lease.Epoch,
		Target:   regA2.Machine.ID,
		Tool:     c.ToolSessionHistoryList,
		Deadline: stack.clk.Now().Add(5 * time.Second),
	})
	if !c.IsCode(err, c.CodeDenied) {
		t.Fatalf("expected CodeDenied for hook_worker calling session_history_list, got %v", err)
	}
	events, err := stack.auditEvents(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if !slices.ContainsFunc(events, func(e c.AuditEvent) bool {
		return e.Kind == c.AuditAuthDenied && e.Tool == c.ToolSessionHistoryList && e.Task == hookTask.ID
	}) {
		t.Fatalf("expected AuditAuthDenied for hook_worker team-lead tool denial, got %+v", events)
	}
}
