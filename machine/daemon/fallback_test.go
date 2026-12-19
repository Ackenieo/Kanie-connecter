package daemon

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"testing"

	c "github.com/machine-mesh/mesh/contracts"
	"github.com/machine-mesh/mesh/contracts/fakes"
	"github.com/machine-mesh/mesh/machine/provider"
)

type failingSpawnProvider struct {
	name string
	err  error
}

func (f failingSpawnProvider) Name() string { return f.name }

func (f failingSpawnProvider) Spawn(context.Context, provider.SpawnSpec) (provider.Session, error) {
	return nil, f.err
}

func TestDaemonCapabilitiesIncludeIDEs(t *testing.T) {
	d := New(Config{
		ProviderImpl:  failingSpawnProvider{name: "opencode"},
		AvailableCLIs: []string{"opencode"},
		AvailableIDEs: []string{"agyide", "vscode"},
		ExtraCaps:     []string{"gpu:rtx"},
	}, fakes.NewWorkspace(fakes.NewClock()))

	caps := d.capabilities()
	for _, want := range []string{"provider:opencode", "cli:opencode", "ide:agyide", "ide:vscode", "gpu:rtx"} {
		if !slices.Contains(caps, want) {
			t.Fatalf("missing capability %q in %v", want, caps)
		}
	}
	if slices.Contains(caps, "cli:agy") {
		t.Fatalf("unexpected phantom cli:agy in %v", caps)
	}
}

func TestDaemonSpawnFallbackOnPrimaryFailure(t *testing.T) {
	d := New(Config{
		ProviderImpl:  failingSpawnProvider{name: "agy", err: errors.New(`exec: "agy": executable file not found`)},
		AvailableCLIs: []string{"agy", "opencode"},
		ProviderResolver: func(name, _ string) provider.Provider {
			if name == "opencode" {
				return provider.NewScript()
			}
			return failingSpawnProvider{name: name, err: errors.New("not installed")}
		},
	}, fakes.NewWorkspace(fakes.NewClock()))

	payload, err := json.Marshal(map[string]any{
		"summary": "fallback worked",
	})
	if err != nil {
		t.Fatal(err)
	}
	at := &activeTask{
		task: c.Task{ID: c.NewTaskID()},
	}
	sess, err := d.spawnTaskProvider(context.Background(), at, provider.SpawnSpec{
		Task:          at.task.ID,
		Prompt:        string(payload),
		WorkspaceRoot: t.TempDir(),
	})
	if err != nil {
		t.Fatalf("spawnTaskProvider fallback failed: %v", err)
	}
	var sawDone bool
	for ev := range sess.Events() {
		if ev.Kind == "exit" && ev.ExitCode == 0 {
			sawDone = true
		}
	}
	if !sawDone {
		t.Fatalf("expected fallback script session to exit cleanly")
	}

	// If no fallback candidate succeeds, return an error containing both primary & fallback failures.
	dFail := New(Config{
		ProviderImpl:  failingSpawnProvider{name: "agy", err: errors.New("primary missing")},
		AvailableCLIs: []string{"claude"},
		ProviderResolver: func(name, _ string) provider.Provider {
			return failingSpawnProvider{name: name, err: errors.New("fallback missing")}
		},
	}, fakes.NewWorkspace(fakes.NewClock()))
	if _, err := dFail.spawnTaskProvider(context.Background(), at, provider.SpawnSpec{}); err == nil {
		t.Fatalf("expected error when both primary and fallback fail")
	}
}

func TestDaemonExplicitClientNoSilentFallbackAndForwardsSpec(t *testing.T) {
	var seenSpec provider.SpawnSpec
	var seenBackend string
	d := New(Config{
		ProviderImpl:  failingSpawnProvider{name: "opencode", err: errors.New("primary failed")},
		AvailableCLIs: []string{"opencode"},
		ProviderResolver: func(name, _ string) provider.Provider {
			if name == "opencode" {
				return provider.NewScript()
			}
			return failingSpawnProvider{name: name, err: errors.New("missing " + name)}
		},
	}, fakes.NewWorkspace(fakes.NewClock()))

	// Requesting an unavailable explicit client must NOT fall back to opencode.
	atNoFallback := &activeTask{
		task: c.Task{ID: c.NewTaskID(), Client: "agyide", Model: "claude-5.5", Effort: "high"},
	}
	if _, err := d.spawnTaskProvider(context.Background(), atNoFallback, provider.SpawnSpec{Model: "claude-5.5", Effort: "high"}); err == nil {
		t.Fatalf("expected explicit client agyide failure not to fallback silently")
	}

	// Verify explicit client selects mapped backend and preserves Model/Effort on SpawnSpec.
	d2 := New(Config{
		ProviderImpl:  failingSpawnProvider{name: "claude", err: errors.New("unused")},
		AvailableCLIs: []string{"codex"},
		ProviderResolver: func(name, _ string) provider.Provider {
			seenBackend = name
			return spyProvider{name: name, onSpawn: func(spec provider.SpawnSpec) { seenSpec = spec }}
		},
	}, fakes.NewWorkspace(fakes.NewClock()))
	payload, _ := json.Marshal(map[string]any{"summary": "ok"})
	atCodex := &activeTask{
		task: c.Task{ID: c.NewTaskID(), Client: "gptide", Model: "gpt-5.4", Effort: "xhigh"},
	}
	sess, err := d2.spawnTaskProvider(context.Background(), atCodex, provider.SpawnSpec{
		Task:          atCodex.task.ID,
		Prompt:        string(payload),
		Model:         atCodex.task.Model,
		Effort:        atCodex.task.Effort,
		WorkspaceRoot: t.TempDir(),
	})
	if err != nil {
		t.Fatalf("spawnTaskProvider gptide: %v", err)
	}
	for range sess.Events() {
	}
	if seenBackend != "codex" || seenSpec.Model != "gpt-5.4" || seenSpec.Effort != "xhigh" {
		t.Fatalf("unexpected backend=%q spec=%+v", seenBackend, seenSpec)
	}
}

type spyProvider struct {
	name    string
	onSpawn func(provider.SpawnSpec)
}

func (s spyProvider) Name() string { return s.name }

func (s spyProvider) Spawn(ctx context.Context, spec provider.SpawnSpec) (provider.Session, error) {
	if s.onSpawn != nil {
		s.onSpawn(spec)
	}
	return provider.NewScript().Spawn(ctx, spec)
}
