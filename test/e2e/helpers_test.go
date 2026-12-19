package e2e_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/machine-mesh/mesh/cli"
	"github.com/machine-mesh/mesh/cloud/broker"
	"github.com/machine-mesh/mesh/cloud/identity"
	"github.com/machine-mesh/mesh/cloud/imgw"
	"github.com/machine-mesh/mesh/cloud/memory"
	"github.com/machine-mesh/mesh/cloud/scheduler"
	"github.com/machine-mesh/mesh/cloud/vcs"
	"github.com/machine-mesh/mesh/cloud/workflow"
	"github.com/machine-mesh/mesh/cloud/xfer"
	c "github.com/machine-mesh/mesh/contracts"
	"github.com/machine-mesh/mesh/contracts/fakes"
	"github.com/machine-mesh/mesh/machine/provider"
)

type realStack struct {
	pool       *pgxpool.Pool
	clk        *fakes.Clock
	dir        identity.Service
	tasks      c.TaskService
	mem        c.Memory
	snippets   c.SnippetStore
	audit      c.AuditSink
	fakesAudit *fakes.Audit
	grants     *spyGrantStore
	im         *notifyIM
	gw         *imgw.Gateway
	vcsSrv     *vcs.Server
	xferSrv    *xfer.Server
	workflows  *workflow.Service
	router     *broker.Router
	brokerSrv  *broker.Server
	httpSrv    *httptest.Server
	adminToken string
	reposRoot  string
}

func newRealStack(t *testing.T) *realStack {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	clk := fakes.NewClock()
	clk.Advance(time.Since(clk.Now()))

	var (
		pool       *pgxpool.Pool
		dir        identity.Service
		tasks      c.TaskService
		mem        c.Memory
		snippets   c.SnippetStore
		audit      c.AuditSink
		fakesAudit *fakes.Audit
		baseGrants c.GrantStore
		brokerSrv  *broker.Server
	)
	onRevoke := func(id c.MachineID) {
		if brokerSrv != nil {
			brokerSrv.Revoke(id, "machine revoked")
		}
	}

	if dsn := os.Getenv("TEST_DATABASE_URL"); dsn != "" {
		var err error
		pool, err = pgxpool.New(ctx, dsn)
		if err != nil {
			t.Fatalf("pgxpool.New: %v", err)
		}
		if err := ensureTestMigrations(ctx, pool); err != nil {
			pool.Close()
			t.Fatalf("ensureTestMigrations: %v", err)
		}
		if _, err := pool.Exec(ctx, `TRUNCATE TABLE audit_events, grants, task_events, tasks, peer_rules, machines, bind_codes, im_bindings, users, memories CASCADE`); err != nil {
			pool.Close()
			t.Fatalf("truncate postgres: %v", err)
		}
		dir = identity.NewPostgres(pool, clk, onRevoke)
		tasks = scheduler.NewPostgres(pool, clk, dir, scheduler.Config{UserQuota: c.DefaultUserQuota})
		mem = memory.NewPostgres(pool, clk)
		var snpErr error
		snippets, snpErr = memory.NewPostgresSnippets(pool, clk)
		if snpErr != nil {
			t.Fatalf("memory.NewPostgresSnippets: %v", snpErr)
		}
		audit = &pgAuditSink{pool: pool, clock: clk}
		baseGrants = &pgGrantStore{pool: pool, clock: clk}
	} else {
		dir = identity.NewInMemory()
		tasks = scheduler.NewInMemory(clk, dir, c.DefaultUserQuota)
		mem = memory.NewInMemory(clk)
		snippets = memory.NewInMemorySnippets(clk)
		fakesAudit = fakes.NewAudit(clk)
		audit = fakesAudit
		baseGrants = fakes.NewGrantStore(clk)
	}

	grants := &spyGrantStore{inner: baseGrants}
	im := newNotifyIM()
	var gw *imgw.Gateway
	var wfSrv *workflow.Service
	wfDeps := workflow.Deps{
		Dir:   dir,
		Tasks: tasks,
		Clock: clk,
		OnTaskSubmitted: func(ctx context.Context, task c.Task) {
			if brokerSrv != nil {
				brokerSrv.NotifyOffer(ctx, task)
			}
		},
		OnTaskCancelled: func(ctx context.Context, task c.Task) {
			if brokerSrv != nil && task.Assigned != "" {
				_ = brokerSrv.CancelTask(ctx, task.Assigned, task.ID, "workflow cancelled")
			}
		},
		OnProgress: func(ctx context.Context, runID c.WorkflowRunID, text string) {
			if gw != nil {
				_ = gw.NotifyWorkflowProgress(ctx, runID, text)
			}
		},
	}
	if pool != nil {
		var wfErr error
		wfSrv, wfErr = workflow.NewPostgres(pool, wfDeps)
		if wfErr != nil {
			t.Fatalf("workflow.NewPostgres: %v", wfErr)
		}
	} else {
		wfSrv = workflow.NewInMemory(wfDeps)
	}
	gw = imgw.NewGateway(imgw.Config{}, imgw.Deps{
		IM:        im,
		Dir:       dir,
		Tasks:     tasks,
		Audit:     audit,
		Clock:     clk,
		Grants:    grants,
		Routing:   dir,
		Workflows: wfSrv,
	})
	reposRoot := t.TempDir()
	vcsSrv := vcs.NewServer(vcs.Config{
		ReposRoot:          reposRoot,
		MaxConcurrentPacks: vcs.DefaultMaxConcurrentPacks,
		Dir:                dir,
		Grants:             grants,
		Clock:              clk,
	})
	xferSrv, err := xfer.NewServer(xfer.Config{
		RootDir: filepath.Join(reposRoot, "_xfer"),
		Clock:   clk,
		Audit:   audit,
	}, pool)
	if err != nil {
		t.Fatalf("xfer.NewServer: %v", err)
	}
	deps := broker.Deps{
		Dir:       dir,
		Tasks:     tasks,
		Mem:       mem,
		Audit:     audit,
		Clock:     clk,
		Grants:    grants,
		Confirm:   gw,
		VCS:       vcsSrv,
		Xfer:      xferSrv,
		Workflows: wfSrv,
		Snippets:  snippets,
	}
	router := broker.NewRouter(deps)
	brokerSrv = broker.NewServer(deps, router)

	const adminTok = "adm_e2e_secret"
	mux := http.NewServeMux()
	mux.HandleFunc("GET "+c.RouteHealthz, func(w http.ResponseWriter, _ *http.Request) {
		writeRESTJSON(w, http.StatusOK, map[string]any{"ok": true, "postgres": pool != nil})
	})
	brokerSrv.RegisterRoutes(mux)
	vcsSrv.RegisterRoutes(mux)
	mux.HandleFunc("GET "+c.RouteConsoleAttach, func(w http.ResponseWriter, r *http.Request) {
		hdr := r.Header.Get("Authorization")
		const prefix = "Bearer "
		if !strings.HasPrefix(hdr, prefix) {
			http.Error(w, "missing bearer token", http.StatusUnauthorized)
			return
		}
		tok := strings.TrimSpace(strings.TrimPrefix(hdr, prefix))
		if tok == adminTok {
			brokerSrv.ServeConsoleAttach(w, r, c.User{ID: "usr_admin", Name: "admin", Role: c.RoleAdmin})
			return
		}
		actor, uErr := dir.AuthenticateUser(r.Context(), tok)
		if uErr != nil {
			http.Error(w, uErr.Error(), http.StatusUnauthorized)
			return
		}
		brokerSrv.ServeConsoleAttach(w, r, actor)
	})
	(&restAPI{
		dir: dir, tasks: tasks, broker: brokerSrv, vcs: vcsSrv, xfer: xferSrv,
		grants: grants, audit: audit, clock: clk, adminToken: adminTok,
	}).register(mux)

	httpSrv := httptest.NewServer(mux)
	gwErrCh := make(chan error, 1)
	go func() { gwErrCh <- gw.Run(ctx) }()
	select {
	case <-im.ready:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for imgw.Gateway to attach IM handler")
	}

	t.Cleanup(func() {
		cancel()
		<-gwErrCh
		brokerSrv.Close()
		httpSrv.Close()
		if pool != nil {
			pool.Close()
		}
	})

	return &realStack{
		pool: pool, clk: clk, dir: dir, tasks: tasks, mem: mem, snippets: snippets,
		audit: audit, fakesAudit: fakesAudit, grants: grants, im: im,
		gw: gw, vcsSrv: vcsSrv, xferSrv: xferSrv, workflows: wfSrv, router: router, brokerSrv: brokerSrv,
		httpSrv: httpSrv, adminToken: adminTok, reposRoot: reposRoot,
	}
}

func (s *realStack) wsURL() string {
	return "ws" + strings.TrimPrefix(s.httpSrv.URL, "http") + "/v1/machine/connect"
}

func (s *realStack) vcsURL() string {
	return s.httpSrv.URL + "/git"
}

func (s *realStack) auditEvents(ctx context.Context) ([]c.AuditEvent, error) {
	if s.fakesAudit != nil {
		return s.fakesAudit.Events(), nil
	}
	rows, err := s.pool.Query(ctx, `
		SELECT id, at, kind, actor, on_behalf_of, task_id, machine_id, target_id, tool, tool_call_id, allowed, code, detail
		FROM audit_events ORDER BY at ASC, id ASC`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []c.AuditEvent
	for rows.Next() {
		var e c.AuditEvent
		var kind, code string
		if err := rows.Scan(&e.ID, &e.At, &kind, &e.Actor, &e.OnBehalfOf, &e.Task, &e.Machine, &e.Target, &e.Tool, &e.ToolCall, &e.Allowed, &code, &e.Detail); err != nil {
			return nil, err
		}
		e.Kind = c.AuditKind(kind)
		e.Code = c.Code(code)
		out = append(out, e)
	}
	return out, rows.Err()
}

func runMeshctlJSON[T any](t *testing.T, serverURL, token string, args ...string) T {
	t.Helper()
	full := append([]string{"--server", serverURL, "--token", token, "--json"}, args...)
	var out bytes.Buffer
	if err := cli.RunWithClient(context.Background(), full, &out, nil); err != nil {
		t.Fatalf("meshctl %v failed: %v", args, err)
	}
	var res T
	if err := json.Unmarshal(out.Bytes(), &res); err != nil {
		t.Fatalf("decode meshctl %v output %q: %v", args, out.String(), err)
	}
	return res
}

func runMeshctlErr(serverURL, token string, args ...string) error {
	full := append([]string{"--server", serverURL, "--token", token, "--json"}, args...)
	var out bytes.Buffer
	return cli.RunWithClient(context.Background(), full, &out, nil)
}

func waitUntil(t *testing.T, timeout time.Duration, desc string, cond func() bool) {
	t.Helper()
	if cond() {
		return
	}
	deadline := time.Now().Add(timeout)
	tk := time.NewTicker(15 * time.Millisecond)
	defer tk.Stop()
	for time.Now().Before(deadline) {
		<-tk.C
		if cond() {
			return
		}
	}
	t.Fatalf("timed out after %s waiting for: %s", timeout, desc)
}

func runGit(t *testing.T, dir, token string, args ...string) (string, error) {
	t.Helper()
	base := []string{"-c", "core.autocrlf=false", "-c", "core.safecrlf=false", "-c", "user.name=e2e", "-c", "user.email=e2e@local"}
	if token != "" {
		base = append(base, "-c", "http.extraHeader=Authorization: Bearer "+token)
	}
	if dir != "" {
		base = append(base, "-C", dir)
	}
	cmd := exec.Command("git", append(base, args...)...)
	cmd.Env = append(os.Environ(), "GIT_TERMINAL_PROMPT=0", "LC_ALL=C")
	out, err := cmd.CombinedOutput()
	return string(out), err
}

func writeFileShellCmd(relPath, content string) string {
	if runtime.GOOS == "windows" {
		winPath := strings.ReplaceAll(relPath, "/", `\`)
		dir := filepath.Dir(winPath)
		if dir != "." {
			return fmt.Sprintf(`(if not exist "%s" mkdir "%s") && (echo %s)>"%s"`, dir, dir, content, winPath)
		}
		return fmt.Sprintf(`(echo %s)>"%s"`, content, winPath)
	}
	dir := filepath.Dir(relPath)
	if dir != "." {
		return fmt.Sprintf(`mkdir -p %q && printf '%%s\n' %q > %q`, dir, content, relPath)
	}
	return fmt.Sprintf(`printf '%%s\n' %q > %q`, content, relPath)
}

func readFileShellCmd(relPath string) string {
	if runtime.GOOS == "windows" {
		return fmt.Sprintf(`type "%s"`, strings.ReplaceAll(relPath, "/", `\`))
	}
	return fmt.Sprintf(`cat %q`, relPath)
}

type notifyIM struct {
	*fakes.IM
	readyOnce sync.Once
	ready     chan struct{}
	asked     chan c.ConfirmPrompt
	sent      chan fakes.SentMessage
}

func newNotifyIM() *notifyIM {
	return &notifyIM{
		IM:    fakes.NewIM(),
		ready: make(chan struct{}),
		asked: make(chan c.ConfirmPrompt, 8),
		sent:  make(chan fakes.SentMessage, 32),
	}
}

func (n *notifyIM) Run(ctx context.Context, handle func(context.Context, c.IMInbound)) error {
	n.readyOnce.Do(func() { close(n.ready) })
	return n.IM.Run(ctx, handle)
}

func (n *notifyIM) Send(ctx context.Context, chat c.IMChat, text string) (c.IMMessageRef, error) {
	ref, err := n.IM.Send(ctx, chat, text)
	if err == nil {
		select {
		case n.sent <- fakes.SentMessage{Ref: ref, Text: text}:
		default:
		}
	}
	return ref, err
}

func (n *notifyIM) AskConfirm(ctx context.Context, p c.ConfirmPrompt) (c.IMMessageRef, error) {
	ref, err := n.IM.AskConfirm(ctx, p)
	if err == nil {
		n.asked <- p
	}
	return ref, err
}

type spyGrantStore struct {
	inner c.GrantStore
	mu    sync.Mutex
	last  string
}

func (s *spyGrantStore) Issue(ctx context.Context, scope c.GrantScope, ttl time.Duration) (string, time.Time, error) {
	tok, exp, err := s.inner.Issue(ctx, scope, ttl)
	if err == nil {
		s.mu.Lock()
		s.last = tok
		s.mu.Unlock()
	}
	return tok, exp, err
}

func (s *spyGrantStore) Consume(ctx context.Context, scope c.GrantScope, rawToken string) error {
	return s.inner.Consume(ctx, scope, rawToken)
}

func (s *spyGrantStore) lastToken() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.last
}

type briefSpyProvider struct {
	inner  provider.Provider
	mu     sync.Mutex
	briefs map[c.TaskID]string
	gateMu sync.Mutex
	gated  map[string]chan struct{}
}

func newBriefSpyProvider() *briefSpyProvider {
	return &briefSpyProvider{
		inner:  provider.NewScript(),
		briefs: make(map[c.TaskID]string),
		gated:  make(map[string]chan struct{}),
	}
}

func (p *briefSpyProvider) Name() string { return p.inner.Name() }

func (p *briefSpyProvider) Spawn(ctx context.Context, spec provider.SpawnSpec) (provider.Session, error) {
	p.mu.Lock()
	p.briefs[spec.Task] = spec.Brief
	p.mu.Unlock()

	p.gateMu.Lock()
	ch := p.gated[spec.Prompt]
	p.gateMu.Unlock()
	if ch != nil {
		select {
		case <-ch:
		case <-ctx.Done():
			return nil, c.Errorf(c.CodeCancelled, "gated spawn cancelled")
		}
	}
	return p.inner.Spawn(ctx, spec)
}

func (p *briefSpyProvider) briefFor(id c.TaskID) (string, bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	v, ok := p.briefs[id]
	return v, ok
}

func (p *briefSpyProvider) setGate(prompt string) chan struct{} {
	ch := make(chan struct{})
	p.gateMu.Lock()
	p.gated[prompt] = ch
	p.gateMu.Unlock()
	return ch
}

type sparseOverrideWS struct {
	c.Workspace
	paths []string
}

func (w *sparseOverrideWS) Open(ctx context.Context, req c.OpenRequest) (c.WorkspaceHandle, error) {
	if req.Base != "" && len(req.Paths) == 0 {
		req.Paths = slices.Clone(w.paths)
	}
	return w.Workspace.Open(ctx, req)
}
