package fakes

import (
	"context"
	"time"

	c "github.com/Ackenieo/ssrconnecter/contracts"
)

type grantRecord struct {
	project   c.ProjectID
	changeset c.ChangesetID
	target    string
	expires   time.Time
}

// IssuePromoteGrant issues a single-use short-lived grant on Workspace for
// promoting a changeset to target (tier-2 action after CanConfirm succeeds).
func (w *Workspace) IssuePromoteGrant(project c.ProjectID, id c.ChangesetID, target string, ttl time.Duration) string {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.grants == nil {
		w.grants = map[string]grantRecord{}
	}
	tok := "grt_" + randHex(16)
	w.grants[tok] = grantRecord{
		project:   project,
		changeset: id,
		target:    target,
		expires:   w.clock.Now().Add(ttl),
	}
	return tok
}

// Promote implements contracts.Promoter on Workspace.
func (w *Workspace) Promote(_ context.Context, project c.ProjectID, id c.ChangesetID, target string, grant string) error {
	if grant == "" {
		return c.Errorf(c.CodeDenied, "promote requires an IM approval grant")
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	g, ok := w.grants[grant]
	if !ok {
		return c.Errorf(c.CodeDenied, "invalid or already used grant")
	}
	delete(w.grants, grant) // single-use
	if w.clock.Now().After(g.expires) {
		return c.Errorf(c.CodeDenied, "grant expired")
	}
	if g.project != project || g.changeset != id || g.target != target {
		return c.Errorf(c.CodeDenied, "grant scope mismatch")
	}
	p, err := w.project(project, false)
	if err != nil {
		return err
	}
	if _, ok := p.changesets[id]; !ok {
		return c.Errorf(c.CodeNotFound, "changeset %s", id)
	}
	if target == "main" {
		p.main = id
	} else {
		p.tags["branch/"+target] = id
	}
	return nil
}

var _ c.Promoter = (*Workspace)(nil)
