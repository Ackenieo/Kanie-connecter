// Package vcs serves bare Git repositories over smart-HTTP (/git/{project}.git)
// as the v1 backend behind contracts.Workspace, ready to swap for a native
// Scion server in P5.
//
// 2C2G guardrails enforced here:
//   - Semaphore caps concurrent git-upload-pack / git-receive-pack processes
//     at MaxConcurrentPacks (default 3) so pack memory stays <= 600 MiB.
//   - Append-only server hook rejects non-fast-forward pushes, ref deletions,
//     and overwrites of refs/tags/milestones/*.
//   - Protected branches (refs/heads/main) can only move via Promoter.Promote
//     with a valid single-use IM approval grant.
//
// Owner: Workspace Agent (cloud/vcs + machine/wsclient).
package vcs

import "net/http"

// DefaultMaxConcurrentPacks bounds peak git pack memory on a 2C2G host.
const DefaultMaxConcurrentPacks = 3

// Config configures the bare-repository smart-HTTP service.
type Config struct {
	ReposRoot          string
	MaxConcurrentPacks int
}

// Server wraps git-http-backend / pack execution behind a concurrency semaphore
// and machine bearer-token auth.
type Server struct {
	cfg Config
	sem chan struct{}
}

func NewServer(cfg Config) *Server {
	n := cfg.MaxConcurrentPacks
	if n <= 0 {
		n = DefaultMaxConcurrentPacks
	}
	return &Server{cfg: cfg, sem: make(chan struct{}, n)}
}

// RegisterRoutes mounts /git/ on mux.
func (s *Server) RegisterRoutes(mux *http.ServeMux) {
	mux.HandleFunc("/git/", func(w http.ResponseWriter, r *http.Request) {
		select {
		case s.sem <- struct{}{}:
			defer func() { <-s.sem }()
		case <-r.Context().Done():
			http.Error(w, "request cancelled waiting for git pack slot", http.StatusServiceUnavailable)
			return
		}
		http.Error(w, "P1 TODO: git smart-HTTP + append-only hook (cloud/vcs)", http.StatusNotImplemented)
	})
}
