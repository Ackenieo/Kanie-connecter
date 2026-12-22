package daemon

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	c "github.com/machine-mesh/mesh/contracts"
	"github.com/machine-mesh/mesh/contracts/fakes"
	"github.com/machine-mesh/mesh/machine/provider"
	"github.com/machine-mesh/mesh/machine/wsclient"
)

type captureProvider struct {
	name  string
	mu    sync.Mutex
	specs []provider.SpawnSpec
}

func (p *captureProvider) Name() string { return p.name }

func (p *captureProvider) Spawn(_ context.Context, spec provider.SpawnSpec) (provider.Session, error) {
	p.mu.Lock()
	p.specs = append(p.specs, spec)
	p.mu.Unlock()
	ch := make(chan provider.Event, 3)
	ch <- provider.Event{Kind: "session_init", SessionID: "native-sess-001"}
	ch <- provider.Event{Kind: "text", Text: "acknowledged injected context"}
	ch <- provider.Event{Kind: "exit", ExitCode: 0}
	close(ch)
	return &captureSession{events: ch}, nil
}

type captureSession struct{ events chan provider.Event }

func (s *captureSession) ID() string                    { return "cap" }
func (s *captureSession) Events() <-chan provider.Event { return s.events }
func (s *captureSession) Cancel(context.Context) error  { return nil }

func TestHistoryInjectionClosesLoopIntoNextTurn(t *testing.T) {
	ctx := context.Background()
	clk := fakes.NewClock()
	dir := t.TempDir()
	ws := wsclient.NewInMemory(clk)
	prov := &captureProvider{name: "agy"}

	d := New(Config{
		WorkDir:      dir,
		Provider:     "agy",
		ProviderImpl: prov,
		Clock:        clk,
		DisableP2P:   true,
	}, ws)

	// 1. Inject history via brief_mount for agy/agyide.
	rawArgs, _ := json.Marshal(c.SessionHistoryInjectArgs{
		Client: "agyide",
		Cwd:    dir,
		Mode:   "brief_mount",
		Text:   "PROJECT_FACT: always use parameterized SQL",
	})
	if _, err := d.execSessionHistoryInject(ctx, nil, c.RoleTeamLead, rawArgs); err != nil {
		t.Fatalf("execSessionHistoryInject: %v", err)
	}
	// Verify file exists AND pending injection queued for next turn.
	entries, _ := os.ReadDir(filepath.Join(dir, ".mesh-memory"))
	if len(entries) != 1 {
		t.Fatalf("expected 1 mounted memory file, got %d", len(entries))
	}

	// 2. Run next task turn; verify injected context reaches provider SpawnSpec.Brief.
	at := &activeTask{
		task:  c.Task{ID: c.NewTaskID(), Project: c.NewProjectID(), Prompt: "check sql rule", Client: "agyide"},
		epoch: 1,
		done:  make(chan struct{}),
	}
	d.executeTask(ctx, at, &c.Brief{Text: "cloud brief"})

	prov.mu.Lock()
	if len(prov.specs) != 1 {
		prov.mu.Unlock()
		t.Fatalf("expected 1 spawn, got %d", len(prov.specs))
	}
	spec := prov.specs[0]
	prov.mu.Unlock()

	if !strings.Contains(spec.Brief, "PROJECT_FACT: always use parameterized SQL") {
		t.Fatalf("expected injected history text in SpawnSpec.Brief, got:\n%s", spec.Brief)
	}

	// 3. Subsequent fork injection populates ResumeSessionID automatically when task has none.
	d.enqueuePendingInjection(pendingInjection{
		Client:          "agy",
		ResumeSessionID: "forked-sess-999",
	})
	d.executeTask(ctx, at, nil)

	prov.mu.Lock()
	if len(prov.specs) < 2 {
		prov.mu.Unlock()
		t.Fatalf("expected 2 spawns, got %d", len(prov.specs))
	}
	second := prov.specs[1]
	prov.mu.Unlock()
	if second.ResumeSessionID != "forked-sess-999" {
		t.Fatalf("expected adopted ResumeSessionID=forked-sess-999, got %q", second.ResumeSessionID)
	}
	if strings.Contains(second.Brief, "[Mesh Authority Runtime]") {
		t.Fatalf("expected resumed turn to skip boilerplate brief, got:\n%s", second.Brief)
	}
}
