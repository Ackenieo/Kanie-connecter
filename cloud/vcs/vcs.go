// Package vcs serves bare Git repositories over smart-HTTP (/git/{project}.git)
// as the v1 backend behind contracts.Workspace, ready to swap for a native
// Scion server in P5.
//
// 2C2G guardrails enforced here:
//   - Semaphore caps concurrent git-upload-pack / git-receive-pack processes
//     at MaxConcurrentPacks (default 3) so pack memory stays <= 600 MiB.
//   - Dual append-only guard (pre-CGI pkt-line check + server pre-receive hook)
//     rejects non-fast-forward pushes, ref deletions, direct pushes to main,
//     and overwrites of refs/tags/milestones/*.
//   - Protected branches (refs/heads/main) can only move via Promoter.Promote
//     with a valid single-use IM approval grant.
//
// Owner: Workspace Agent (cloud/vcs + machine/wsclient).
package vcs

import (
	"context"
	"log/slog"
	"net/http"
	"path/filepath"
	"strings"
	"sync"

	c "github.com/machine-mesh/mesh/contracts"
)

// DefaultMaxConcurrentPacks bounds peak git pack memory on a 2C2G host.
const DefaultMaxConcurrentPacks = 3

// Config configures the bare-repository smart-HTTP service.
type Config struct {
	ReposRoot          string
	MaxConcurrentPacks int
	Dir                c.Directory // optional: when non-nil, require Bearer machine token on /git/
	Grants             c.GrantStore
	Clock              c.Clock
}

type repoGate struct {
	done chan struct{}
	err  error
}

// Server wraps git-http-backend / pack execution behind a concurrency semaphore,
// append-only receive guards, and optional machine bearer-token auth.
type Server struct {
	cfg         Config
	sem         chan struct{}
	httpBackend string
	backendErr  error

	mu       sync.Mutex
	inited   map[string]bool
	inflight map[string]*repoGate
}

var _ c.VCSAdmin = (*Server)(nil)

// NewServer constructs a VCS smart-HTTP and admin server.
func NewServer(cfg Config) *Server {
	if cfg.MaxConcurrentPacks <= 0 {
		cfg.MaxConcurrentPacks = DefaultMaxConcurrentPacks
	}
	if cfg.Clock == nil {
		cfg.Clock = c.SystemClock{}
	}
	backend, err := locateHTTPBackend()
	if err != nil {
		slog.Error("vcs: locate git-http-backend failed", "err", err)
	}
	return &Server{
		cfg:         cfg,
		sem:         make(chan struct{}, cfg.MaxConcurrentPacks),
		httpBackend: backend,
		backendErr:  err,
		inited:      make(map[string]bool),
		inflight:    make(map[string]*repoGate),
	}
}

// RegisterRoutes mounts /git/ on mux.
func (s *Server) RegisterRoutes(mux *http.ServeMux) {
	mux.HandleFunc("/git/", s.handleGit)
}

func (s *Server) handleGit(w http.ResponseWriter, r *http.Request) {
	machine, ok := s.authenticate(w, r)
	if !ok {
		return
	}
	proj, subPath, err := parseGitPath(r.URL.Path)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	if s.cfg.Dir != nil && !c.CanAccessProject(machine, c.ProjectID(proj)) {
		slog.Warn("vcs: project access denied", "project_id", proj, "machine_id", machine.ID)
		http.Error(w, "machine not permitted for project", http.StatusForbidden)
		return
	}
	machineID := machine.ID
	if s.backendErr != nil {
		http.Error(w, "git-http-backend unavailable", http.StatusInternalServerError)
		return
	}

	select {
	case s.sem <- struct{}{}:
		defer func() { <-s.sem }()
	case <-r.Context().Done():
		http.Error(w, "request cancelled waiting for git pack slot", http.StatusServiceUnavailable)
		return
	}

	repoDir, err := s.ensureRepo(r.Context(), proj)
	if err != nil {
		slog.Error("vcs: init repo failed", "project_id", proj, "machine_id", machineID, "err", err)
		http.Error(w, "failed to initialize repository", http.StatusInternalServerError)
		return
	}

	if r.Method == http.MethodPost && subPath == "/git-receive-pack" {
		status, msg := guardReceivePack(r.Context(), repoDir, r)
		if status != 0 {
			slog.Warn("vcs: receive-pack rejected", "project_id", proj, "machine_id", machineID, "err", msg)
			http.Error(w, msg, status)
			return
		}
	}

	absRoot, err := filepath.Abs(s.cfg.ReposRoot)
	if err != nil {
		http.Error(w, "invalid repos root", http.StatusInternalServerError)
		return
	}
	s.serveCGI(w, r, absRoot, machineID)
}

func (s *Server) authenticate(w http.ResponseWriter, r *http.Request) (c.Machine, bool) {
	if s.cfg.Dir == nil {
		return c.Machine{}, true
	}
	authz := r.Header.Get("Authorization")
	const prefix = "Bearer "
	if !strings.HasPrefix(authz, prefix) {
		http.Error(w, "missing bearer token", http.StatusUnauthorized)
		return c.Machine{}, false
	}
	tok := strings.TrimSpace(strings.TrimPrefix(authz, prefix))
	if tok == "" {
		http.Error(w, "empty bearer token", http.StatusUnauthorized)
		return c.Machine{}, false
	}
	m, err := s.cfg.Dir.AuthenticateMachine(r.Context(), tok)
	if err != nil {
		http.Error(w, "unauthorized", http.StatusUnauthorized)
		return c.Machine{}, false
	}
	return m, true
}

func parseGitPath(urlPath string) (project string, subPath string, err error) {
	if !strings.HasPrefix(urlPath, "/git/") {
		return "", "", c.Errorf(c.CodeInvalidArgument, "invalid git path")
	}
	rest := strings.TrimPrefix(urlPath, "/git/")
	slash := strings.IndexByte(rest, '/')
	var seg string
	if slash < 0 {
		seg = rest
		subPath = ""
	} else {
		seg = rest[:slash]
		subPath = rest[slash:]
	}
	if !strings.HasSuffix(seg, ".git") {
		return "", "", c.Errorf(c.CodeInvalidArgument, "repository path must end in .git")
	}
	proj := strings.TrimSuffix(seg, ".git")
	if !validProjectName(proj) {
		return "", "", c.Errorf(c.CodeInvalidArgument, "invalid project name")
	}
	return proj, subPath, nil
}

func validProjectName(name string) bool {
	if name == "" || len(name) > 128 || strings.Contains(name, "..") {
		return false
	}
	for _, r := range name {
		if !(r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || r >= '0' && r <= '9' || r == '_' || r == '-' || r == '.') {
			return false
		}
	}
	return true
}

func (s *Server) repoPath(proj c.ProjectID) (string, error) {
	if !validProjectName(string(proj)) {
		return "", c.Errorf(c.CodeInvalidArgument, "invalid project %q", proj)
	}
	return filepath.Join(s.cfg.ReposRoot, string(proj)+".git"), nil
}

func (s *Server) ensureRepo(ctx context.Context, proj string) (string, error) {
	repoDir, err := s.repoPath(c.ProjectID(proj))
	if err != nil {
		return "", err
	}

	s.mu.Lock()
	if s.inited[proj] {
		s.mu.Unlock()
		return repoDir, nil
	}
	if g, ok := s.inflight[proj]; ok {
		s.mu.Unlock()
		<-g.done
		return repoDir, g.err
	}
	g := &repoGate{done: make(chan struct{})}
	s.inflight[proj] = g
	s.mu.Unlock()

	err = initBareRepo(ctx, repoDir)

	s.mu.Lock()
	delete(s.inflight, proj)
	if err == nil {
		s.inited[proj] = true
	}
	g.err = err
	s.mu.Unlock()
	close(g.done)

	return repoDir, err
}
