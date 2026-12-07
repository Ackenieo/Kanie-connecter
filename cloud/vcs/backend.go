package vcs

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/cgi"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"

	c "github.com/Ackenieo/ssrconnecter/contracts"
)

const preReceiveHook = `#!/bin/sh
set -eu
ZERO="0000000000000000000000000000000000000000"
while read -r old new ref; do
  if [ "$new" = "$ZERO" ]; then
    echo "mesh: ref deletion rejected: $ref" >&2
    exit 1
  fi
  case "$ref" in
    refs/heads/main)
      echo "mesh: direct push to refs/heads/main rejected; use Promote" >&2
      exit 1
      ;;
    refs/tags/milestones/*)
      if [ "$old" != "$ZERO" ]; then
        echo "mesh: milestone tag is immutable: $ref" >&2
        exit 1
      fi
      ;;
  esac
  if [ "$old" != "$ZERO" ]; then
    if ! git merge-base --is-ancestor "$old" "$new" 2>/dev/null; then
      echo "mesh: non-fast-forward update rejected: $ref" >&2
      exit 1
    fi
  fi
done
`

func locateHTTPBackend() (string, error) {
	out, err := exec.Command("git", "--exec-path").Output()
	if err != nil {
		return "", fmt.Errorf("vcs.locateHTTPBackend git --exec-path: %w", err)
	}
	execPath := strings.TrimSpace(string(out))
	name := "git-http-backend"
	if runtime.GOOS == "windows" {
		name = "git-http-backend.exe"
	}
	p := filepath.Join(execPath, name)
	info, err := os.Stat(p)
	if err != nil {
		return "", fmt.Errorf("vcs.locateHTTPBackend stat %s: %w", p, err)
	}
	if info.IsDir() {
		return "", fmt.Errorf("vcs.locateHTTPBackend %s is a directory", p)
	}
	return p, nil
}

func initBareRepo(ctx context.Context, repoDir string) error {
	headFile := filepath.Join(repoDir, "HEAD")
	if _, err := os.Stat(headFile); err != nil {
		if err := os.MkdirAll(repoDir, 0o755); err != nil {
			return fmt.Errorf("vcs.initBareRepo mkdir %s: %w", repoDir, err)
		}
		if _, err := runGit(ctx, "", "init", "--bare", repoDir); err != nil {
			return fmt.Errorf("vcs.initBareRepo git init: %w", err)
		}
	}

	configs := [][2]string{
		{"pack.windowMemory", "64m"},
		{"pack.threads", "1"},
		{"receive.denyNonFastForwards", "true"},
		{"receive.denyDeletes", "true"},
		{"http.receivepack", "true"},
		{"http.uploadpack", "true"},
	}
	for _, kv := range configs {
		if _, err := runGit(ctx, repoDir, "config", kv[0], kv[1]); err != nil {
			return fmt.Errorf("vcs.initBareRepo config %s: %w", kv[0], err)
		}
	}

	hookPath := filepath.Join(repoDir, "hooks", "pre-receive")
	if err := os.MkdirAll(filepath.Dir(hookPath), 0o755); err != nil {
		return fmt.Errorf("vcs.initBareRepo mkdir hooks: %w", err)
	}
	if err := os.WriteFile(hookPath, []byte(preReceiveHook), 0o755); err != nil {
		return fmt.Errorf("vcs.initBareRepo write hook: %w", err)
	}
	return nil
}

func (s *Server) serveCGI(w http.ResponseWriter, r *http.Request, absRoot string, machineID c.MachineID) {
	remoteUser := "mesh"
	if machineID != "" {
		remoteUser = string(machineID)
	}
	env := []string{
		"GIT_PROJECT_ROOT=" + filepath.ToSlash(absRoot),
		"GIT_HTTP_EXPORT_ALL=1",
		"REMOTE_USER=" + remoteUser,
	}
	h := &cgi.Handler{
		Path: s.httpBackend,
		Root: "/git",
		Dir:  absRoot,
		Env:  env,
		InheritEnv: []string{
			"PATH", "SystemRoot", "COMSPEC", "PATHEXT", "WINDIR", "TEMP", "TMP", "HOME",
		},
		Stderr: io.Discard,
	}
	h.ServeHTTP(w, r)
}

func runGit(ctx context.Context, repoDir string, args ...string) (string, error) {
	fullArgs := args
	if repoDir != "" {
		fullArgs = append([]string{"-C", repoDir}, args...)
	}
	cmd := exec.CommandContext(ctx, "git", fullArgs...)
	cmd.Env = append(os.Environ(), "GIT_TERMINAL_PROMPT=0", "LC_ALL=C")
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		return stdout.String(), fmt.Errorf("git %s: %w (%s)", strings.Join(args, " "), err, strings.TrimSpace(stderr.String()))
	}
	return stdout.String(), nil
}
