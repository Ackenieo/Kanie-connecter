package identity

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"encoding/json"
	"errors"

	"github.com/jackc/pgx/v5"
	c "github.com/machine-mesh/mesh/contracts"
)

func (s *postgresStore) BindMachinePubKey(ctx context.Context, id c.MachineID, pubKey []byte) error {
	if id == "" || len(pubKey) != ed25519.PublicKeySize {
		return c.Errorf(c.CodeInvalidArgument, "machine id and valid ed25519 public key required")
	}
	tag, err := s.pool.Exec(ctx,
		`UPDATE machines
		 SET auth_pub_key = $2
		 WHERE id = $1 AND revoked = FALSE AND (auth_pub_key IS NULL OR auth_pub_key = $2)`,
		string(id), pubKey,
	)
	if err != nil {
		return c.Errorf(c.CodeInternal, "bind machine pubkey failed")
	}
	if tag.RowsAffected() > 0 {
		return nil
	}
	var (
		revoked bool
		pinned  []byte
	)
	qErr := s.pool.QueryRow(ctx,
		`SELECT revoked, auth_pub_key FROM machines WHERE id = $1`,
		string(id),
	).Scan(&revoked, &pinned)
	if errors.Is(qErr, pgx.ErrNoRows) {
		return c.Errorf(c.CodeNotFound, "machine %s", id)
	}
	if qErr != nil {
		return c.Errorf(c.CodeInternal, "verify machine pubkey state failed")
	}
	if revoked {
		return c.Errorf(c.CodeDenied, "machine %s is revoked", id)
	}
	if len(pinned) > 0 && !bytes.Equal(pinned, pubKey) {
		return c.Errorf(c.CodeConflict, "machine %s auth pubkey already pinned", id)
	}
	return c.Errorf(c.CodeConflict, "machine %s auth pubkey conflict", id)
}

func (s *postgresStore) UpsertPeerPolicy(ctx context.Context, manifest c.PeerPolicyManifest) error {
	if err := c.VerifyPeerPolicy(manifest, manifest.Machine, nil, 1); err != nil {
		return err
	}
	rawJSON, err := json.Marshal(manifest)
	if err != nil {
		return c.Errorf(c.CodeInternal, "marshal peer policy failed")
	}

	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return c.Errorf(c.CodeInternal, "begin peer policy transaction failed")
	}
	defer func() {
		// Best-effort rollback on early return; no-op after Commit.
		_ = tx.Rollback(ctx)
	}()

	var (
		revoked bool
		pinned  []byte
	)
	err = tx.QueryRow(ctx,
		`SELECT revoked, auth_pub_key FROM machines WHERE id = $1 FOR UPDATE`,
		string(manifest.Machine),
	).Scan(&revoked, &pinned)
	if errors.Is(err, pgx.ErrNoRows) {
		return c.Errorf(c.CodeNotFound, "machine %s", manifest.Machine)
	}
	if err != nil {
		return c.Errorf(c.CodeInternal, "lock machine for peer policy failed")
	}
	if revoked {
		return c.Errorf(c.CodeDenied, "machine %s is revoked", manifest.Machine)
	}
	if err := c.VerifyPeerPolicy(manifest, manifest.Machine, ed25519.PublicKey(pinned), 1); err != nil {
		return err
	}

	var existingRaw []byte
	var existingRev int64
	err = tx.QueryRow(ctx,
		`SELECT revision, manifest_json FROM peer_policy_manifests WHERE machine_id = $1 FOR UPDATE`,
		string(manifest.Machine),
	).Scan(&existingRev, &existingRaw)
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		return c.Errorf(c.CodeInternal, "load existing peer policy failed")
	}
	if err == nil {
		if int64(manifest.Revision) < existingRev {
			return c.Errorf(c.CodeConflict, "peer policy revision rollback for %s: %d < %d", manifest.Machine, manifest.Revision, existingRev)
		}
		if int64(manifest.Revision) == existingRev {
			var existing c.PeerPolicyManifest
			if json.Unmarshal(existingRaw, &existing) == nil && c.EqualPeerPolicy(existing, manifest) {
				return nil
			}
			return c.Errorf(c.CodeConflict, "peer policy equivocation for %s at revision %d", manifest.Machine, manifest.Revision)
		}
	}

	if len(pinned) == 0 {
		if _, err := tx.Exec(ctx,
			`UPDATE machines SET auth_pub_key = $2 WHERE id = $1`,
			string(manifest.Machine), manifest.PubKey,
		); err != nil {
			return c.Errorf(c.CodeInternal, "pin machine pubkey failed")
		}
	}

	_, err = tx.Exec(ctx,
		`INSERT INTO peer_policy_manifests
			(machine_id, pub_key, revision, allow_same_owner, manifest_json, signature, issued_at, updated_at)
		 VALUES ($1, $2, $3, $4, $5::jsonb, $6, $7, $8)
		 ON CONFLICT (machine_id) DO UPDATE
		 SET pub_key = EXCLUDED.pub_key,
		     revision = EXCLUDED.revision,
		     allow_same_owner = EXCLUDED.allow_same_owner,
		     manifest_json = EXCLUDED.manifest_json,
		     signature = EXCLUDED.signature,
		     issued_at = EXCLUDED.issued_at,
		     updated_at = EXCLUDED.updated_at`,
		string(manifest.Machine),
		manifest.PubKey,
		int64(manifest.Revision),
		manifest.AllowSameOwner,
		rawJSON,
		manifest.Signature,
		manifest.IssuedAt.UTC(),
		s.clock.Now().UTC(),
	)
	if err != nil {
		return c.Errorf(c.CodeInternal, "upsert peer policy failed")
	}
	if err := tx.Commit(ctx); err != nil {
		return c.Errorf(c.CodeInternal, "commit peer policy transaction failed")
	}
	return nil
}

func (s *postgresStore) PeerPolicy(ctx context.Context, target c.MachineID) (c.PeerPolicyManifest, error) {
	if target == "" {
		return c.PeerPolicyManifest{}, c.Errorf(c.CodeInvalidArgument, "target machine required")
	}
	var (
		pinned  []byte
		rawJSON []byte
		sig     []byte
		pubCol  []byte
		revCol  *int64
	)
	err := s.pool.QueryRow(ctx,
		`SELECT m.auth_pub_key, p.manifest_json, p.signature, p.pub_key, p.revision
		 FROM machines m
		 LEFT JOIN peer_policy_manifests p ON p.machine_id = m.id
		 WHERE m.id = $1`,
		string(target),
	).Scan(&pinned, &rawJSON, &sig, &pubCol, &revCol)
	if errors.Is(err, pgx.ErrNoRows) {
		return c.PeerPolicyManifest{}, c.Errorf(c.CodeNotFound, "machine %s", target)
	}
	if err != nil {
		return c.PeerPolicyManifest{}, c.Errorf(c.CodeInternal, "query peer policy failed")
	}
	if len(rawJSON) == 0 {
		return c.PeerPolicyManifest{}, c.Errorf(c.CodeNotFound, "peer policy for %s", target)
	}
	manifest, vErr := decodeAndVerifyStoredPolicy(target, pinned, pubCol, sig, revCol, rawJSON)
	if vErr != nil {
		return c.PeerPolicyManifest{}, vErr
	}
	return manifest, nil
}

func (s *postgresStore) ListPeerPolicies(ctx context.Context) ([]c.PeerPolicyManifest, error) {
	rows, err := s.pool.Query(ctx,
		`SELECT m.id, m.auth_pub_key, p.manifest_json, p.signature, p.pub_key, p.revision
		 FROM peer_policy_manifests p
		 JOIN machines m ON m.id = p.machine_id
		 WHERE m.revoked = FALSE
		 ORDER BY m.id ASC`,
	)
	if err != nil {
		return nil, c.Errorf(c.CodeInternal, "list peer policies failed")
	}
	defer rows.Close()

	var out []c.PeerPolicyManifest
	for rows.Next() {
		var (
			mid     c.MachineID
			pinned  []byte
			rawJSON []byte
			sig     []byte
			pubCol  []byte
			revCol  *int64
		)
		if err := rows.Scan(&mid, &pinned, &rawJSON, &sig, &pubCol, &revCol); err != nil {
			return nil, c.Errorf(c.CodeInternal, "scan peer policy failed")
		}
		manifest, vErr := decodeAndVerifyStoredPolicy(mid, pinned, pubCol, sig, revCol, rawJSON)
		if vErr != nil {
			// Skip tampered rows so callers fail closed per machine.
			continue
		}
		out = append(out, manifest)
	}
	if err := rows.Err(); err != nil {
		return nil, c.Errorf(c.CodeInternal, "iterate peer policies failed")
	}
	return out, nil
}

func (s *postgresStore) PeerRules(ctx context.Context) ([]c.PeerRule, error) {
	policies, err := s.ListPeerPolicies(ctx)
	if err != nil {
		return nil, err
	}
	now := s.clock.Now().UTC()
	var out []c.PeerRule
	for _, p := range policies {
		out = append(out, p.ActivePeerRules(now)...)
	}
	return out, nil
}

func decodeAndVerifyStoredPolicy(target c.MachineID, pinned, pubCol, sig []byte, revCol *int64, rawJSON []byte) (c.PeerPolicyManifest, error) {
	var manifest c.PeerPolicyManifest
	if err := json.Unmarshal(rawJSON, &manifest); err != nil {
		return c.PeerPolicyManifest{}, c.Errorf(c.CodeUnauthenticated, "stored peer policy corrupt for %s", target)
	}
	if err := c.VerifyPeerPolicy(manifest, target, ed25519.PublicKey(pinned), 1); err != nil {
		return c.PeerPolicyManifest{}, c.Errorf(c.CodeUnauthenticated, "stored peer policy verification failed for %s", target)
	}
	if len(pubCol) > 0 && !bytes.Equal(pubCol, manifest.PubKey) {
		return c.PeerPolicyManifest{}, c.Errorf(c.CodeUnauthenticated, "stored peer policy pubkey mismatch for %s", target)
	}
	if len(sig) > 0 && !bytes.Equal(sig, manifest.Signature) {
		return c.PeerPolicyManifest{}, c.Errorf(c.CodeUnauthenticated, "stored peer policy signature mismatch for %s", target)
	}
	if revCol != nil && uint64(*revCol) != manifest.Revision {
		return c.PeerPolicyManifest{}, c.Errorf(c.CodeUnauthenticated, "stored peer policy revision mismatch for %s", target)
	}
	return manifest, nil
}
