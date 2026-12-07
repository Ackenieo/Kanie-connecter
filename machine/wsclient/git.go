package wsclient

import (
	"context"
	"os"
	"path/filepath"
	"regexp"
	"strings"

	c "github.com/Ackenieo/ssrconnecter/contracts"
)

var validTagName = regexp.MustCompile(`^[A-Za-z0-9._-]{1,64}$`)

// Open materializes a local partial-clone / sparse workspace for req.
func (g *gitWorkspace) Open(ctx context.Context, req c.OpenRequest) (c.WorkspaceHandle, error) {
	if req.Project == "" {
		return c.WorkspaceHandle{}, c.Errorf(c.CodeInvalidArgument, "project required")
	}
	if req.Base != "" && !req.Base.Valid() {
		return c.WorkspaceHandle{}, c.Errorf(c.CodeInvalidArgument, "invalid base changeset %q", req.Base)
	}

	g.flushPending(ctx)

	cacheDir, err := g.ensureCache(ctx, req.Project)
	if err != nil {
		return c.WorkspaceHandle{}, err
	}

	baseHash, err := g.resolveBase(ctx, req.Project, cacheDir, req.Base)
	if err != nil {
		return c.WorkspaceHandle{}, err
	}

	wsID := c.NewWorkspaceID()
	wsDir := filepath.Join(g.cfg.WorktreesDir, string(wsID))
	if err := g.initWorktree(ctx, req.Project, cacheDir, wsDir, baseHash, req.Paths); err != nil {
		_ = os.RemoveAll(wsDir) // best-effort cleanup of half-initialized worktree
		return c.WorkspaceHandle{}, err
	}

	var baseID c.ChangesetID
	if baseHash != "" {
		baseID = c.ChangesetFromHash(baseHash)
	}
	h := c.WorkspaceHandle{
		ID:      wsID,
		Project: req.Project,
		Root:    wsDir,
		Base:    baseID,
	}

	g.mu.Lock()
	g.open[wsID] = &openWS{handle: h, req: req, gate: newOpGate()}
	g.mu.Unlock()
	return h, nil
}

// Snapshot commits working-tree edits (preserving sparse SKIP_WORKTREE paths)
// with Mesh-* trailers and pushes the changeset ref to cloud/vcs or queues it.
func (g *gitWorkspace) Snapshot(ctx context.Context, ws c.WorkspaceID, meta c.SnapshotMeta) (c.SnapshotResult, error) {
	o, err := g.lookupWS(ws)
	if err != nil {
		return c.SnapshotResult{}, err
	}
	o.gate.lock()
	defer o.gate.unlock()

	return g.snapshotLocked(ctx, o, meta)
}

func (g *gitWorkspace) snapshotLocked(ctx context.Context, o *openWS, meta c.SnapshotMeta) (c.SnapshotResult, error) {
	if o.closed {
		return c.SnapshotResult{}, c.Errorf(c.CodeNotFound, "workspace %s", o.handle.ID)
	}
	wsDir := o.handle.Root

	headOID, headExists := g.headOID(ctx, wsDir)
	statusOut, err := g.runGit(ctx, wsDir, "status", "--porcelain")
	if err != nil {
		return c.SnapshotResult{}, c.Errorf(c.CodeInternal, "git status: %v", err)
	}
	if headExists && strings.TrimSpace(statusOut) == "" {
		parent := g.parentOf(ctx, wsDir, headOID)
		g.flushPending(ctx)
		return c.SnapshotResult{
			Changeset: c.ChangesetFromHash(headOID),
			Parent:    parent,
			Created:   false,
		}, nil
	}

	if _, err := g.runGit(ctx, wsDir, "add", "--sparse", "-A"); err != nil {
		return c.SnapshotResult{}, c.Errorf(c.CodeInternal, "git add: %v", err)
	}

	meta = fillMetaDefaults(meta, o.req)
	msg := formatCommitMessage(meta)
	if _, err := g.runGitWithInput(ctx, wsDir, msg, "commit", "--allow-empty", "-F", "-"); err != nil {
		return c.SnapshotResult{}, c.Errorf(c.CodeInternal, "git commit: %v", err)
	}

	newOID, ok := g.headOID(ctx, wsDir)
	if !ok {
		return c.SnapshotResult{}, c.Errorf(c.CodeInternal, "missing HEAD after commit")
	}

	ref := "refs/changesets/" + newOID
	refspec := newOID + ":" + ref
	if _, err := g.runGit(ctx, wsDir, "push", "cache", refspec); err != nil {
		return c.SnapshotResult{}, c.Errorf(c.CodeInternal, "push to local cache: %v", err)
	}

	var parent c.ChangesetID
	if headExists {
		parent = c.ChangesetFromHash(headOID)
	}
	cs := c.ChangesetFromHash(newOID)

	if _, pushErr := g.runGit(ctx, wsDir, "push", "origin", refspec); pushErr != nil {
		classified := classifyPushError(pushErr)
		if isPolicyError(classified) {
			return c.SnapshotResult{}, classified
		}
		if qErr := g.pending.enqueue(pendingEntry{
			Project: o.handle.Project,
			OID:     newOID,
			Ref:     ref,
		}); qErr != nil {
			return c.SnapshotResult{}, c.Errorf(c.CodeInternal, "queue offline snapshot: %v", qErr)
		}
		return c.SnapshotResult{Changeset: cs, Parent: parent, Created: true, Pending: true}, nil
	}

	g.flushPending(ctx)
	return c.SnapshotResult{Changeset: cs, Parent: parent, Created: true}, nil
}

// Restore resets the sparse workspace to changeset to, discarding unsnapshotted edits.
func (g *gitWorkspace) Restore(ctx context.Context, ws c.WorkspaceID, to c.ChangesetID) error {
	if !to.Valid() {
		return c.Errorf(c.CodeInvalidArgument, "invalid changeset %q", to)
	}
	o, err := g.lookupWS(ws)
	if err != nil {
		return err
	}
	o.gate.lock()
	defer o.gate.unlock()

	if o.closed {
		return c.Errorf(c.CodeNotFound, "workspace %s", ws)
	}
	cacheDir, err := g.ensureCache(ctx, o.handle.Project)
	if err != nil {
		return err
	}
	oid := to.Hash()
	if err := g.ensureChangesetInCache(ctx, o.handle.Project, cacheDir, oid); err != nil {
		return err
	}
	if _, err := g.runGit(ctx, o.handle.Root, "reset", "--hard", oid); err != nil {
		return c.Errorf(c.CodeInternal, "git reset: %v", err)
	}
	if _, err := g.runGit(ctx, o.handle.Root, "clean", "-fd"); err != nil {
		return c.Errorf(c.CodeInternal, "git clean: %v", err)
	}
	return nil
}

// Diff returns changed files and unified patch (capped at MaxToolOutput) between from and to.
func (g *gitWorkspace) Diff(ctx context.Context, project c.ProjectID, from, to c.ChangesetID) (c.Diff, error) {
	if project == "" || !from.Valid() || !to.Valid() {
		return c.Diff{}, c.Errorf(c.CodeInvalidArgument, "project and valid changesets required")
	}
	g.flushPending(ctx)

	cacheDir, err := g.ensureCache(ctx, project)
	if err != nil {
		return c.Diff{}, err
	}
	fromOID, toOID := from.Hash(), to.Hash()
	if err := g.ensureChangesetInCache(ctx, project, cacheDir, fromOID); err != nil {
		return c.Diff{}, err
	}
	if err := g.ensureChangesetInCache(ctx, project, cacheDir, toOID); err != nil {
		return c.Diff{}, err
	}

	statusOut, err := g.runGit(ctx, cacheDir, "diff", "--no-renames", "--name-status", "-z", fromOID, toOID)
	if err != nil {
		return c.Diff{}, c.Errorf(c.CodeInternal, "git diff status: %v", err)
	}
	patchOut, err := g.runGit(ctx, cacheDir, "diff", "--no-renames", fromOID, toOID)
	if err != nil {
		return c.Diff{}, c.Errorf(c.CodeInternal, "git diff patch: %v", err)
	}

	files := parseDiffNameStatusZ(statusOut)
	var truncated bool
	if len(patchOut) > c.MaxToolOutput {
		patchOut = patchOut[:c.MaxToolOutput]
		truncated = true
	}
	return c.Diff{Files: files, Patch: patchOut, Truncated: truncated}, nil
}

// Get parses parent, timestamp, and Mesh-* trailers from changeset id.
func (g *gitWorkspace) Get(ctx context.Context, project c.ProjectID, id c.ChangesetID) (c.Changeset, error) {
	if project == "" || !id.Valid() {
		return c.Changeset{}, c.Errorf(c.CodeInvalidArgument, "project and valid changeset required")
	}
	cacheDir, err := g.ensureCache(ctx, project)
	if err != nil {
		return c.Changeset{}, err
	}
	oid := id.Hash()
	if err := g.ensureChangesetInCache(ctx, project, cacheDir, oid); err != nil {
		return c.Changeset{}, err
	}
	out, err := g.runGit(ctx, cacheDir, "show", "-s", "--format=%P%x00%ct%x00%s%x00%b", oid)
	if err != nil {
		return c.Changeset{}, c.Errorf(c.CodeNotFound, "changeset %s", id)
	}
	parent, createdAt, meta, err := parseCommitShow(out)
	if err != nil {
		return c.Changeset{}, c.Errorf(c.CodeInternal, "parse commit: %v", err)
	}
	return c.Changeset{
		ID:        id,
		Project:   project,
		Parent:    parent,
		Meta:      meta,
		CreatedAt: createdAt,
	}, nil
}

// Tag creates an immutable milestone tag refs/tags/milestones/<name> on the remote.
func (g *gitWorkspace) Tag(ctx context.Context, project c.ProjectID, id c.ChangesetID, name string) error {
	if project == "" || !id.Valid() || !validTagName.MatchString(name) {
		return c.Errorf(c.CodeInvalidArgument, "invalid project, changeset, or tag name")
	}
	g.flushPending(ctx)

	cacheDir, err := g.ensureCache(ctx, project)
	if err != nil {
		return err
	}
	oid := id.Hash()
	if err := g.ensureChangesetInCache(ctx, project, cacheDir, oid); err != nil {
		return err
	}

	ref := "refs/tags/milestones/" + name
	existing, err := g.runGit(ctx, cacheDir, "ls-remote", "--tags", "origin", ref)
	if err != nil {
		return classifyPushError(err)
	}
	if strings.TrimSpace(existing) != "" {
		return c.Errorf(c.CodeConflict, "tag %q already exists", name)
	}

	if _, err := g.runGit(ctx, cacheDir, "push", "origin", oid+":"+ref); err != nil {
		return classifyPushError(err)
	}
	return nil
}

// ResolveTag resolves refs/tags/milestones/<name> via remote ls-remote.
func (g *gitWorkspace) ResolveTag(ctx context.Context, project c.ProjectID, name string) (c.ChangesetID, error) {
	if project == "" || !validTagName.MatchString(name) {
		return "", c.Errorf(c.CodeInvalidArgument, "invalid project or tag name")
	}
	ref := "refs/tags/milestones/" + name
	out, err := g.runGit(ctx, "", "ls-remote", "--tags", g.remoteURL(project), ref, ref+"^{}")
	if err != nil {
		return "", classifyPushError(err)
	}
	oid := parseLSRemoteTag(out)
	if oid == "" {
		return "", c.Errorf(c.CodeNotFound, "tag %q", name)
	}
	return c.ChangesetFromHash(oid), nil
}

// Close snapshots unsaved edits (unless discard is true) and removes the worktree directory.
func (g *gitWorkspace) Close(ctx context.Context, ws c.WorkspaceID, discard bool) error {
	o, err := g.lookupWS(ws)
	if err != nil {
		return err
	}
	o.gate.lock()
	defer o.gate.unlock()

	if o.closed {
		return c.Errorf(c.CodeNotFound, "workspace %s", ws)
	}
	if !discard {
		if _, err := g.snapshotLocked(ctx, o, c.SnapshotMeta{Reason: "auto: close"}); err != nil {
			return err
		}
	}
	o.closed = true
	g.mu.Lock()
	delete(g.open, ws)
	g.mu.Unlock()

	if err := os.RemoveAll(o.handle.Root); err != nil {
		return c.Errorf(c.CodeInternal, "remove worktree: %v", err)
	}
	return nil
}

func fillMetaDefaults(meta c.SnapshotMeta, req c.OpenRequest) c.SnapshotMeta {
	if meta.Task == "" {
		meta.Task = req.Task
	}
	if meta.Machine == "" {
		meta.Machine = req.Machine
	}
	if meta.User == "" {
		meta.User = req.User
	}
	return meta
}
