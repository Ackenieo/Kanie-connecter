package fakes

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"maps"
	"regexp"
	"slices"
	"strings"
	"sync"

	c "github.com/Ackenieo/ssrconnecter/contracts"
)

// Workspace is an in-memory contracts.Workspace with git-sparse semantics.
// Tests edit files through WriteFile/ReadFile/DeleteFile instead of disk.
type Workspace struct {
	mu       sync.Mutex
	clock    c.Clock
	projects map[c.ProjectID]*wsProject
	open     map[c.WorkspaceID]*wsOpen
	grants   map[string]grantRecord
	counter  int
}

type wsProject struct {
	changesets map[c.ChangesetID]*wsChangeset
	tags       map[string]c.ChangesetID
	main       c.ChangesetID
}

type wsChangeset struct {
	info  c.Changeset
	files map[string]string
}

type wsOpen struct {
	h      c.WorkspaceHandle
	req    c.OpenRequest
	head   c.ChangesetID
	files  map[string]string // materialised (sparse) files
	closed bool
}

var _ c.Workspace = (*Workspace)(nil)

var tagName = regexp.MustCompile(`^[A-Za-z0-9._-]{1,64}$`)

func NewWorkspace(clock c.Clock) *Workspace {
	return &Workspace{clock: clock, projects: map[c.ProjectID]*wsProject{}, open: map[c.WorkspaceID]*wsOpen{}}
}

func inSparse(paths []string, file string) bool {
	if len(paths) == 0 {
		return true
	}
	for _, p := range paths {
		p = strings.TrimSuffix(p, "/")
		if file == p || strings.HasPrefix(file, p+"/") {
			return true
		}
	}
	return false
}

func (w *Workspace) project(id c.ProjectID, create bool) (*wsProject, error) {
	p, ok := w.projects[id]
	if ok {
		return p, nil
	}
	if !create {
		return nil, c.Errorf(c.CodeNotFound, "project %s", id)
	}
	p = &wsProject{changesets: map[c.ChangesetID]*wsChangeset{}, tags: map[string]c.ChangesetID{}}
	root := w.newChangeset(id, "", map[string]string{}, c.SnapshotMeta{Reason: "root"})
	p.changesets[root.info.ID] = root
	p.main = root.info.ID
	w.projects[id] = p
	return p, nil
}

func (w *Workspace) newChangeset(project c.ProjectID, parent c.ChangesetID, files map[string]string, meta c.SnapshotMeta) *wsChangeset {
	w.counter++
	h := sha256.New()
	fmt.Fprintf(h, "%s|%s|%d|", project, parent, w.counter)
	for _, k := range slices.Sorted(maps.Keys(files)) {
		fmt.Fprintf(h, "%s=%s|", k, files[k])
	}
	id := c.ChangesetFromHash(hex.EncodeToString(h.Sum(nil))[:40])
	return &wsChangeset{
		info:  c.Changeset{ID: id, Project: project, Parent: parent, Meta: meta, CreatedAt: w.clock.Now()},
		files: maps.Clone(files),
	}
}

func (w *Workspace) Open(_ context.Context, req c.OpenRequest) (c.WorkspaceHandle, error) {
	if req.Project == "" {
		return c.WorkspaceHandle{}, c.Errorf(c.CodeInvalidArgument, "project required")
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	p, _ := w.project(req.Project, true)
	base := req.Base
	if base == "" {
		base = p.main
	}
	cs, ok := p.changesets[base]
	if !ok {
		return c.WorkspaceHandle{}, c.Errorf(c.CodeNotFound, "changeset %s", base)
	}
	files := map[string]string{}
	for k, v := range cs.files {
		if inSparse(req.Paths, k) {
			files[k] = v
		}
	}
	h := c.WorkspaceHandle{ID: c.NewWorkspaceID(), Project: req.Project, Base: base}
	w.open[h.ID] = &wsOpen{h: h, req: req, head: base, files: files}
	return h, nil
}

func (w *Workspace) get(id c.WorkspaceID) (*wsOpen, error) {
	o, ok := w.open[id]
	if !ok || o.closed {
		return nil, c.Errorf(c.CodeNotFound, "workspace %s", id)
	}
	return o, nil
}

// tree = files outside sparse paths carried from head + materialised files.
func (w *Workspace) tree(o *wsOpen) map[string]string {
	head := w.projects[o.h.Project].changesets[o.head]
	out := map[string]string{}
	for k, v := range head.files {
		if !inSparse(o.req.Paths, k) {
			out[k] = v
		}
	}
	maps.Copy(out, o.files)
	return out
}

func (w *Workspace) Snapshot(_ context.Context, id c.WorkspaceID, meta c.SnapshotMeta) (c.SnapshotResult, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	o, err := w.get(id)
	if err != nil {
		return c.SnapshotResult{}, err
	}
	return w.snapshot(o, meta), nil
}

func (w *Workspace) snapshot(o *wsOpen, meta c.SnapshotMeta) c.SnapshotResult {
	p := w.projects[o.h.Project]
	head := p.changesets[o.head]
	tree := w.tree(o)
	if maps.Equal(tree, head.files) {
		return c.SnapshotResult{Changeset: o.head, Parent: head.info.Parent, Created: false}
	}
	if meta.Task == "" {
		meta.Task = o.req.Task
	}
	if meta.Machine == "" {
		meta.Machine = o.req.Machine
	}
	if meta.User == "" {
		meta.User = o.req.User
	}
	cs := w.newChangeset(o.h.Project, o.head, tree, meta)
	p.changesets[cs.info.ID] = cs
	parent := o.head
	o.head = cs.info.ID
	return c.SnapshotResult{Changeset: cs.info.ID, Parent: parent, Created: true}
}

func (w *Workspace) Restore(_ context.Context, id c.WorkspaceID, to c.ChangesetID) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	o, err := w.get(id)
	if err != nil {
		return err
	}
	cs, ok := w.projects[o.h.Project].changesets[to]
	if !ok {
		return c.Errorf(c.CodeNotFound, "changeset %s in project %s", to, o.h.Project)
	}
	o.files = map[string]string{}
	for k, v := range cs.files {
		if inSparse(o.req.Paths, k) {
			o.files[k] = v
		}
	}
	o.head = to
	return nil
}

func (w *Workspace) Diff(_ context.Context, project c.ProjectID, from, to c.ChangesetID) (c.Diff, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	p, err := w.project(project, false)
	if err != nil {
		return c.Diff{}, err
	}
	a, ok1 := p.changesets[from]
	b, ok2 := p.changesets[to]
	if !ok1 || !ok2 {
		return c.Diff{}, c.Errorf(c.CodeNotFound, "changeset not in project %s", project)
	}
	var d c.Diff
	var patch strings.Builder
	keys := slices.Sorted(maps.Keys(maps.Collect(func(yield func(string, struct{}) bool) {
		for k := range a.files {
			if !yield(k, struct{}{}) {
				return
			}
		}
		for k := range b.files {
			if !yield(k, struct{}{}) {
				return
			}
		}
	})))
	for _, k := range keys {
		av, inA := a.files[k]
		bv, inB := b.files[k]
		switch {
		case !inA:
			d.Files = append(d.Files, c.FileChange{Path: k, Op: c.FileAdded})
		case !inB:
			d.Files = append(d.Files, c.FileChange{Path: k, Op: c.FileDeleted})
		case av != bv:
			d.Files = append(d.Files, c.FileChange{Path: k, Op: c.FileModified})
		default:
			continue
		}
		fmt.Fprintf(&patch, "--- a/%s\n+++ b/%s\n-%s\n+%s\n", k, k, av, bv)
	}
	d.Patch = patch.String()
	if len(d.Patch) > c.MaxToolOutput {
		d.Patch, d.Truncated = d.Patch[:c.MaxToolOutput], true
	}
	return d, nil
}

func (w *Workspace) Get(_ context.Context, project c.ProjectID, id c.ChangesetID) (c.Changeset, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	p, err := w.project(project, false)
	if err != nil {
		return c.Changeset{}, err
	}
	cs, ok := p.changesets[id]
	if !ok {
		return c.Changeset{}, c.Errorf(c.CodeNotFound, "changeset %s", id)
	}
	return cs.info, nil
}

func (w *Workspace) Tag(_ context.Context, project c.ProjectID, id c.ChangesetID, name string) error {
	if !tagName.MatchString(name) {
		return c.Errorf(c.CodeInvalidArgument, "bad tag name %q", name)
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	p, err := w.project(project, false)
	if err != nil {
		return err
	}
	if _, ok := p.changesets[id]; !ok {
		return c.Errorf(c.CodeNotFound, "changeset %s", id)
	}
	if _, exists := p.tags[name]; exists {
		return c.Errorf(c.CodeConflict, "tag %q already exists (tags are immutable)", name)
	}
	p.tags[name] = id
	return nil
}

func (w *Workspace) ResolveTag(_ context.Context, project c.ProjectID, name string) (c.ChangesetID, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	p, err := w.project(project, false)
	if err != nil {
		return "", err
	}
	id, ok := p.tags[name]
	if !ok {
		return "", c.Errorf(c.CodeNotFound, "tag %q", name)
	}
	return id, nil
}

func (w *Workspace) Close(_ context.Context, id c.WorkspaceID, discard bool) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	o, err := w.get(id)
	if err != nil {
		return err
	}
	if !discard {
		w.snapshot(o, c.SnapshotMeta{Reason: "auto: close"})
	}
	o.closed = true
	return nil
}

// ---- test harness helpers (not part of the contract)

func (w *Workspace) WriteFile(id c.WorkspaceID, path, content string) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	o, err := w.get(id)
	if err != nil {
		return err
	}
	if !inSparse(o.req.Paths, path) {
		return c.Errorf(c.CodeInvalidArgument, "%s outside sparse paths", path)
	}
	o.files[path] = content
	return nil
}

func (w *Workspace) ReadFile(id c.WorkspaceID, path string) (string, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	o, err := w.get(id)
	if err != nil {
		return "", err
	}
	v, ok := o.files[path]
	if !ok {
		return "", c.Errorf(c.CodeNotFound, "%s", path)
	}
	return v, nil
}

func (w *Workspace) DeleteFile(id c.WorkspaceID, path string) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	o, err := w.get(id)
	if err != nil {
		return err
	}
	delete(o.files, path)
	return nil
}

// ChangesetFiles exposes a changeset's full tree for tests.
func (w *Workspace) ChangesetFiles(project c.ProjectID, id c.ChangesetID) map[string]string {
	w.mu.Lock()
	defer w.mu.Unlock()
	if p, ok := w.projects[project]; ok {
		if cs, ok := p.changesets[id]; ok {
			return maps.Clone(cs.files)
		}
	}
	return nil
}
