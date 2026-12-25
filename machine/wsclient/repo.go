package wsclient

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"

	c "github.com/machine-mesh/mesh/contracts"
)

func (g *gitWorkspace) remoteURL(project c.ProjectID) string {
	return g.cfg.RemoteBaseURL + "/" + string(project) + ".git"
}

func (g *gitWorkspace) lookupWS(id c.WorkspaceID) (*openWS, error) {
	g.mu.Lock()
	o, ok := g.open[id]
	g.mu.Unlock()
	if !ok {
		return nil, c.Errorf(c.CodeNotFound, "workspace %s", id)
	}
	return o, nil
}

func (g *gitWorkspace) cacheGate(project c.ProjectID) *opGate {
	g.mu.Lock()
	defer g.mu.Unlock()
	gate, ok := g.caches[project]
	if !ok {
		gate = newOpGate()
		g.caches[project] = gate
	}
	return gate
}

func (g *gitWorkspace) ensureCache(ctx context.Context, project c.ProjectID) (string, error) {
	gate := g.cacheGate(project)
	gate.lock()
	defer gate.unlock()

	cacheDir := filepath.Join(g.cfg.CacheDir, string(project)+".git")
	remote := g.remoteURL(project)
	if _, err := os.Stat(filepath.Join(cacheDir, "HEAD")); err != nil {
		if err := os.MkdirAll(cacheDir, 0o755); err != nil {
			return "", c.Errorf(c.CodeInternal, "mkdir cache: %v", err)
		}
		if _, err := g.runGit(ctx, "", "init", "--bare", cacheDir); err != nil {
			return "", c.Errorf(c.CodeInternal, "init cache: %v", err)
		}
		if _, err := g.runGit(ctx, cacheDir, "remote", "add", "origin", remote); err != nil {
			return "", c.Errorf(c.CodeInternal, "add remote: %v", err)
		}
	} else {
		_, _ = g.runGit(ctx, cacheDir, "remote", "set-url", "origin", remote) // keep URL current across restarts
	}
	if _, err := g.runGit(ctx, cacheDir, "config", "remote.origin.promisor", "true"); err != nil {
		return "", c.Errorf(c.CodeInternal, "config promisor: %v", err)
	}
	if _, err := g.runGit(ctx, cacheDir, "config", "remote.origin.partialclonefilter", "blob:none"); err != nil {
		return "", c.Errorf(c.CodeInternal, "config partialclonefilter: %v", err)
	}
	return cacheDir, nil
}

func (g *gitWorkspace) resolveBase(ctx context.Context, project c.ProjectID, cacheDir string, base c.ChangesetID) (string, error) {
	if base == "" {
		// Best-effort fetch of main/changesets; empty remote repos have no refs yet.
		_, _ = g.runGit(ctx, cacheDir, "fetch", "--filter=blob:none", "origin",
			"+refs/heads/*:refs/heads/*", "+refs/changesets/*:refs/changesets/*")
		out, err := g.runGit(ctx, cacheDir, "rev-parse", "--verify", "refs/heads/main")
		if err != nil {
			return "", nil
		}
		return strings.TrimSpace(out), nil
	}

	oid := base.Hash()
	if err := g.ensureChangesetInCache(ctx, project, cacheDir, oid); err != nil {
		return "", err
	}
	return oid, nil
}

func (g *gitWorkspace) ensureChangesetInCache(ctx context.Context, project c.ProjectID, cacheDir, oid string) error {
	if _, err := g.runGit(ctx, cacheDir, "cat-file", "-e", oid+"^{commit}"); err == nil {
		return nil
	}
	refspec := "+refs/changesets/" + oid + ":refs/changesets/" + oid
	if _, err := g.runGit(ctx, cacheDir, "fetch", "--filter=blob:none", "origin", refspec); err != nil {
		// Also try fetching main in case oid was promoted to main without a changesets ref.
		_, _ = g.runGit(ctx, cacheDir, "fetch", "--filter=blob:none", "origin", "+refs/heads/*:refs/heads/*")
	}
	if _, err := g.runGit(ctx, cacheDir, "cat-file", "-e", oid+"^{commit}"); err != nil {
		return c.Errorf(c.CodeNotFound, "changeset %s in project %s", c.ChangesetFromHash(oid), project)
	}
	return nil
}

func (g *gitWorkspace) initWorktree(ctx context.Context, project c.ProjectID, cacheDir, wsDir, baseHash string, paths []string) error {
	if err := os.MkdirAll(wsDir, 0o755); err != nil {
		return c.Errorf(c.CodeInternal, "mkdir worktree: %v", err)
	}
	if _, err := g.runGit(ctx, "", "init", wsDir); err != nil {
		return c.Errorf(c.CodeInternal, "init worktree: %v", err)
	}
	if _, err := g.runGit(ctx, wsDir, "remote", "add", "origin", g.remoteURL(project)); err != nil {
		return c.Errorf(c.CodeInternal, "worktree add origin: %v", err)
	}
	if _, err := g.runGit(ctx, wsDir, "remote", "add", "cache", cacheDir); err != nil {
		return c.Errorf(c.CodeInternal, "worktree add cache: %v", err)
	}
	if _, err := g.runGit(ctx, wsDir, "config", "remote.origin.promisor", "true"); err != nil {
		return c.Errorf(c.CodeInternal, "worktree promisor: %v", err)
	}
	if _, err := g.runGit(ctx, wsDir, "config", "remote.origin.partialclonefilter", "blob:none"); err != nil {
		return c.Errorf(c.CodeInternal, "worktree partialclonefilter: %v", err)
	}

	altFile := filepath.Join(wsDir, ".git", "objects", "info", "alternates")
	altContent := filepath.ToSlash(filepath.Join(cacheDir, "objects")) + "\n"
	if err := os.WriteFile(altFile, []byte(altContent), 0o644); err != nil {
		return c.Errorf(c.CodeInternal, "write alternates: %v", err)
	}

	if len(paths) > 0 {
		if _, err := g.runGit(ctx, wsDir, "sparse-checkout", "init", "--no-cone"); err != nil {
			return c.Errorf(c.CodeInternal, "sparse-checkout init: %v", err)
		}
		patterns := normalizeSparsePatterns(paths)
		args := append([]string{"sparse-checkout", "set", "--no-cone"}, patterns...)
		if _, err := g.runGit(ctx, wsDir, args...); err != nil {
			return c.Errorf(c.CodeInternal, "sparse-checkout set: %v", err)
		}
	}

	if baseHash != "" {
		if _, err := g.runGit(ctx, wsDir, "checkout", "--detach", baseHash); err != nil {
			return c.Errorf(c.CodeInternal, "checkout %s: %v", baseHash, err)
		}
	}
	return nil
}

func normalizeSparsePatterns(paths []string) []string {
	out := make([]string, 0, len(paths))
	for _, p := range paths {
		p = filepath.ToSlash(strings.TrimSpace(p))
		p = strings.TrimPrefix(p, "/")
		p = strings.TrimSuffix(p, "/")
		if p != "" {
			out = append(out, "/"+p)
		}
	}
	return out
}

func (g *gitWorkspace) flushPending(ctx context.Context) {
	g.pending.flush(ctx, func(ctx context.Context, e pendingEntry) error {
		gate := g.cacheGate(e.Project)
		gate.lock()
		defer gate.unlock()

		cacheDir := filepath.Join(g.cfg.CacheDir, string(e.Project)+".git")
		if _, err := os.Stat(filepath.Join(cacheDir, "HEAD")); err != nil {
			return nil // cache gone; drop orphan entry
		}
		_, err := g.runGit(ctx, cacheDir, "push", g.remoteURL(e.Project), e.OID+":"+e.Ref)
		if err != nil {
			return classifyPushError(err)
		}
		return nil
	})
}

func (g *gitWorkspace) headOID(ctx context.Context, dir string) (string, bool) {
	out, err := g.runGit(ctx, dir, "rev-parse", "--verify", "HEAD")
	if err != nil {
		return "", false
	}
	return strings.TrimSpace(out), true
}

func (g *gitWorkspace) parentOf(ctx context.Context, dir, oid string) c.ChangesetID {
	out, err := g.runGit(ctx, dir, "rev-parse", "--verify", oid+"^")
	if err != nil {
		return ""
	}
	return c.ChangesetFromHash(strings.TrimSpace(out))
}

func (g *gitWorkspace) runGit(ctx context.Context, dir string, args ...string) (string, error) {
	return g.runGitWithInput(ctx, dir, "", args...)
}

func (g *gitWorkspace) runGitWithInput(ctx context.Context, dir, stdin string, args ...string) (string, error) {
	base := []string{
		"-c", "core.autocrlf=false",
		"-c", "core.safecrlf=false",
		"-c", "user.name=meshagent",
		"-c", "user.email=meshagent@local",
	}
	if dir != "" {
		base = append(base, "-C", dir)
	}
	fullArgs := append(base, args...)
	cmd := exec.CommandContext(ctx, "git", fullArgs...)
	env := append(os.Environ(), "GIT_TERMINAL_PROMPT=0", "LC_ALL=C")
	// Pass bearer token via GIT_CONFIG_* env vars instead of -c argv so local users
	// cannot read the machine token from /proc/<pid>/cmdline or Win32_Process.
	if g.cfg.Token != "" {
		env = append(env,
			"GIT_CONFIG_COUNT=1",
			"GIT_CONFIG_KEY_0=http.extraHeader",
			"GIT_CONFIG_VALUE_0=Authorization: Bearer "+g.cfg.Token,
		)
	}
	cmd.Env = env
	if stdin != "" {
		cmd.Stdin = strings.NewReader(stdin)
	}
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		return stdout.String(), fmt.Errorf("git %s: %w (%s)", strings.Join(args, " "), err, strings.TrimSpace(stderr.String()))
	}
	return stdout.String(), nil
}

func parseDiffNameStatusZ(raw string) []c.FileChange {
	parts := strings.Split(raw, "\x00")
	var files []c.FileChange
	for i := 0; i+1 < len(parts); i += 2 {
		status := parts[i]
		path := parts[i+1]
		if status == "" || path == "" {
			continue
		}
		var op c.FileOp
		switch status[0] {
		case 'A':
			op = c.FileAdded
		case 'D':
			op = c.FileDeleted
		default:
			op = c.FileModified
		}
		files = append(files, c.FileChange{Path: path, Op: op})
	}
	return files
}

func parseLSRemoteTag(raw string) string {
	var fallback string
	for _, line := range strings.Split(strings.TrimSpace(raw), "\n") {
		fields := strings.Fields(line)
		if len(fields) < 2 {
			continue
		}
		if strings.HasSuffix(fields[1], "^{}") {
			return fields[0]
		}
		fallback = fields[0]
	}
	return fallback
}
