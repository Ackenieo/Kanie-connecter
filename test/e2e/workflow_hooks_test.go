package e2e_test

import (
	"context"
	"encoding/json"
	"strings"
	"sync"
	"testing"
	"time"

	c "github.com/machine-mesh/mesh/contracts"
	"github.com/machine-mesh/mesh/machine/daemon"
	"github.com/machine-mesh/mesh/machine/provider"
	"github.com/machine-mesh/mesh/machine/wsclient"
)

type workflowScriptedProvider struct {
	name    string
	mu      sync.Mutex
	specs   []provider.SpawnSpec
	revHits int
}

func (p *workflowScriptedProvider) Name() string { return p.name }

func (p *workflowScriptedProvider) Spawn(_ context.Context, spec provider.SpawnSpec) (provider.Session, error) {
	p.mu.Lock()
	p.specs = append(p.specs, spec)
	var text string
	switch {
	case strings.Contains(spec.Prompt, "Workflow Step: plan"):
		text = "Plan: 1) implement API, 2) add tests"
	case strings.Contains(spec.Prompt, "Workflow Step: impl"):
		text = "Implemented feature round"
	case strings.Contains(spec.Prompt, "Workflow Step: rev"):
		p.revHits++
		if p.revHits == 1 {
			text = `Review round 1` + "\n" + c.WorkflowVerdictPrefix + ` {"verdict":"revise","feedback":"handle nil edge case"}`
		} else {
			text = `Review round 2` + "\n" + c.WorkflowVerdictPrefix + ` {"verdict":"approve","feedback":"looks great"}`
		}
	default:
		text = "done"
	}
	p.mu.Unlock()

	evCh := make(chan provider.Event, 2)
	evCh <- provider.Event{Kind: "text", Text: text}
	evCh <- provider.Event{Kind: "exit", ExitCode: 0}
	close(evCh)
	return &workflowFakeSession{id: string(c.NewAgentID()), events: evCh}, nil
}

func (p *workflowScriptedProvider) recorded() []provider.SpawnSpec {
	p.mu.Lock()
	defer p.mu.Unlock()
	out := make([]provider.SpawnSpec, len(p.specs))
	copy(out, p.specs)
	return out
}

type workflowFakeSession struct {
	id     string
	events chan provider.Event
}

func (s *workflowFakeSession) ID() string                    { return s.id }
func (s *workflowFakeSession) Events() <-chan provider.Event { return s.events }
func (s *workflowFakeSession) Cancel(context.Context) error  { return nil }

func TestWorkflowHooksEndToEnd(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 25*time.Second)
	defer cancel()

	stack := newRealStack(t)
	alice := runMeshctlJSON[c.User](t, stack.httpSrv.URL, stack.adminToken, "user", "create", "--name", "alice-wf", "--role", "member")
	regAgy := runMeshctlJSON[c.RegisterMachineResponse](t, stack.httpSrv.URL, stack.adminToken, "machine", "register", "--name", "ag-pc", "--owner", string(alice.ID))
	regCodex := runMeshctlJSON[c.RegisterMachineResponse](t, stack.httpSrv.URL, stack.adminToken, "machine", "register", "--name", "cx-pc", "--owner", string(alice.ID))

	provAgy := &workflowScriptedProvider{name: "agy"}
	provCodex := &workflowScriptedProvider{name: "codex"}
	dCtx, dCancel := context.WithCancel(ctx)
	dAgy := daemon.New(daemon.Config{
		CloudURL:          stack.wsURL(),
		Token:             regAgy.Token,
		WorkDir:           t.TempDir(),
		Provider:          "agy",
		ProviderImpl:      provAgy,
		Clock:             stack.clk,
		HeartbeatInterval: 5 * time.Minute,
		ClientCatalog: []c.ClientCapability{
			{Client: "agyide", Kind: "ide", Backend: "agy", Available: true, Models: []string{"claude5.5", "gemini-hydrogen"}},
		},
	}, wsclient.NewInMemory(stack.clk))
	dCodex := daemon.New(daemon.Config{
		CloudURL:          stack.wsURL(),
		Token:             regCodex.Token,
		WorkDir:           t.TempDir(),
		Provider:          "codex",
		ProviderImpl:      provCodex,
		Clock:             stack.clk,
		HeartbeatInterval: 5 * time.Minute,
		ClientCatalog: []c.ClientCapability{
			{Client: "codex", Kind: "cli", Backend: "codex", Available: true, Models: []string{"gpt-5.2"}, Efforts: []string{"medium", "xhigh"}},
		},
	}, wsclient.NewInMemory(stack.clk))

	errA := make(chan error, 1)
	errC := make(chan error, 1)
	go func() { errA <- dAgy.Run(dCtx) }()
	go func() { errC <- dCodex.Run(dCtx) }()
	t.Cleanup(func() {
		dCancel()
		<-errA
		<-errC
	})

	waitUntil(t, 5*time.Second, "both workflow machines online with local MCP", func() bool {
		ep, sec := dAgy.LocalMCPEndpoint()
		if ep == "" || sec == "" {
			return false
		}
		list := runMeshctlJSON[c.ListMachinesResponse](t, stack.httpSrv.URL, stack.adminToken, "machine", "list")
		ready := 0
		for _, m := range list.Machines {
			if (m.ID == regAgy.Machine.ID || m.ID == regCodex.Machine.ID) && m.Online && len(m.ClientCatalog) > 0 {
				ready++
			}
		}
		return ready == 2
	})

	ep, sec := dAgy.LocalMCPEndpoint()
	saveRes := callLocalMCPTool(t, ctx, ep, sec, c.ToolWorkflowSave, map[string]any{
		"name":      "e2e-dev",
		"max_loops": 2,
		"steps": []map[string]any{
			{"id": "plan", "role": "plan", "machine": "ag", "client": "agyide", "model": "claude5.5", "effort": "high"},
			{"id": "impl", "role": "implement", "machine": "ag", "client": "agyide", "model": "gemini-hydrogen", "pass_changeset": true},
			{"id": "rev", "role": "review", "machine": "cx", "client": "codex", "model": "gpt-5.2", "effort": "xhigh", "on_revise": "impl", "on_success": "done"},
		},
	})
	if saveRes.IsError {
		t.Fatalf("mesh_workflow_save failed: %+v", saveRes)
	}

	runRes := callLocalMCPTool(t, ctx, ep, sec, c.ToolWorkflowRun, map[string]any{
		"name":   "e2e-dev",
		"prompt": "build caching layer",
	})
	if runRes.IsError {
		t.Fatalf("mesh_workflow_run failed: %+v", runRes)
	}
	var started c.WorkflowRun
	if err := json.Unmarshal([]byte(runRes.Content[0].Text), &started); err != nil {
		t.Fatalf("decode started WorkflowRun: %v", err)
	}

	var finalRun c.WorkflowRun
	waitUntil(t, 10*time.Second, "workflow run succeeds after revise->impl->approve loop", func() bool {
		stRes := callLocalMCPTool(t, ctx, ep, sec, c.ToolWorkflowStatus, map[string]any{"run_id": started.ID})
		if stRes.IsError {
			return false
		}
		if err := json.Unmarshal([]byte(stRes.Content[0].Text), &finalRun); err != nil {
			return false
		}
		return finalRun.State.Terminal()
	})

	if finalRun.State != c.WorkflowRunSucceeded {
		t.Fatalf("expected WorkflowRunSucceeded, got %+v", finalRun)
	}
	if finalRun.LoopCount != 1 || len(finalRun.StepRuns) != 5 {
		t.Fatalf("expected 1 loop and 5 executed steps (plan,impl,rev,impl,rev), got loop=%d steps=%d", finalRun.LoopCount, len(finalRun.StepRuns))
	}

	agySpecs := provAgy.recorded()
	codexSpecs := provCodex.recorded()
	if len(agySpecs) != 3 || agySpecs[0].Model != "claude5.5" || agySpecs[0].Effort != "high" || agySpecs[1].Model != "gemini-hydrogen" {
		t.Fatalf("unexpected agyide step routing: %+v", agySpecs)
	}
	if len(codexSpecs) != 2 || codexSpecs[0].Model != "gpt-5.2" || codexSpecs[0].Effort != "xhigh" {
		t.Fatalf("unexpected codex review step routing: %+v", codexSpecs)
	}
}
