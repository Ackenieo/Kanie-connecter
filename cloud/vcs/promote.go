package vcs

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"regexp"
	"strings"

	c "github.com/machine-mesh/mesh/contracts"
)

var validTagName = regexp.MustCompile(`^[A-Za-z0-9._-]{1,64}$`)

// Promote advances refs/heads/<target> to id after atomically consuming a
// single-use tier-2 approval grant bound to (project, id, target).
func (s *Server) Promote(ctx context.Context, project c.ProjectID, id c.ChangesetID, target string, grant string) error {
	if project == "" || !id.Valid() || target == "" {
		return c.Errorf(c.CodeInvalidArgument, "project, valid changeset, and target required")
	}
	target = strings.TrimPrefix(target, "refs/heads/")
	if _, err := runGit(ctx, "", "check-ref-format", "refs/heads/"+target); err != nil {
		return c.Errorf(c.CodeInvalidArgument, "invalid target branch %q", target)
	}
	if s.cfg.Grants == nil {
		return c.Errorf(c.CodeDenied, "grant store not configured")
	}

	// Validate repository, commit existence, and fast-forward ancestry BEFORE consuming
	// the single-use grant so transient or invalid promote attempts do not burn approval.
	repoDir, err := s.existingRepo(project)
	if err != nil {
		return err
	}
	oid := id.Hash()
	if !commitExists(ctx, repoDir, oid) {
		return c.Errorf(c.CodeNotFound, "changeset %s", id)
	}

	refName := "refs/heads/" + target
	expectedOld := strings.Repeat("0", len(oid))
	if curOut, rErr := runGit(ctx, repoDir, "rev-parse", "--verify", refName); rErr == nil {
		curOID := strings.TrimSpace(curOut)
		if curOID != "" {
			if curOID != oid && !isAncestor(ctx, repoDir, curOID, oid) {
				return c.Errorf(c.CodeConflict, "non-fast-forward promote to %s rejected (head %s is not an ancestor of %s)", target, curOID, oid)
			}
			expectedOld = curOID
		}
	}

	if err := s.cfg.Grants.Consume(ctx, c.GrantScope{
		Project:   project,
		Changeset: id,
		Target:    target,
	}, grant); err != nil {
		var ce *c.Error
		if errors.As(err, &ce) {
			return ce
		}
		return c.Errorf(c.CodeDenied, "grant rejected")
	}

	if _, err := runGit(ctx, repoDir, "update-ref", refName, oid, expectedOld); err != nil {
		return c.Errorf(c.CodeConflict, "update-ref failed (concurrent update on %s)", target)
	}
	return nil
}

// Tag creates an immutable milestone tag under refs/tags/milestones/<name>.
func (s *Server) Tag(ctx context.Context, project c.ProjectID, id c.ChangesetID, name string) error {
	if project == "" || !id.Valid() || !validTagName.MatchString(name) {
		return c.Errorf(c.CodeInvalidArgument, "invalid project, changeset, or tag name")
	}
	repoDir, err := s.existingRepo(project)
	if err != nil {
		return err
	}
	oid := id.Hash()
	if !commitExists(ctx, repoDir, oid) {
		return c.Errorf(c.CodeNotFound, "changeset %s", id)
	}
	ref := "refs/tags/milestones/" + name
	if refExists(ctx, repoDir, ref) {
		return c.Errorf(c.CodeConflict, "tag %q already exists", name)
	}
	zeroOID := strings.Repeat("0", len(oid))
	if _, err := runGit(ctx, repoDir, "update-ref", ref, oid, zeroOID); err != nil {
		if refExists(ctx, repoDir, ref) {
			return c.Errorf(c.CodeConflict, "tag %q already exists", name)
		}
		return c.Errorf(c.CodeInternal, "create tag failed")
	}
	return nil
}

// ResolveTag resolves refs/tags/milestones/<name> to its ChangesetID.
func (s *Server) ResolveTag(ctx context.Context, project c.ProjectID, name string) (c.ChangesetID, error) {
	if project == "" || !validTagName.MatchString(name) {
		return "", c.Errorf(c.CodeInvalidArgument, "invalid project or tag name")
	}
	repoDir, err := s.existingRepo(project)
	if err != nil {
		return "", err
	}
	ref := "refs/tags/milestones/" + name + "^{commit}"
	out, err := runGit(ctx, repoDir, "rev-parse", "--verify", ref)
	if err != nil {
		return "", c.Errorf(c.CodeNotFound, "tag %q", name)
	}
	return c.ChangesetFromHash(strings.TrimSpace(out)), nil
}

func (s *Server) existingRepo(project c.ProjectID) (string, error) {
	repoDir, err := s.repoPath(project)
	if err != nil {
		return "", err
	}
	if _, err := os.Stat(filepath.Join(repoDir, "HEAD")); err != nil {
		if os.IsNotExist(err) {
			return "", c.Errorf(c.CodeNotFound, "project %s", project)
		}
		return "", c.Errorf(c.CodeInternal, "stat project %s", project)
	}
	return repoDir, nil
}
