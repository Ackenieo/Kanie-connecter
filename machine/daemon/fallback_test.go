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
