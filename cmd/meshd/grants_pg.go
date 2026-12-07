package main

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"time"

	c "github.com/Ackenieo/ssrconnecter/contracts"
	"github.com/jackc/pgx/v5/pgxpool"
)

type pgGrantStore struct {
	pool  *pgxpool.Pool
	clock c.Clock
}

var _ c.GrantStore = (*pgGrantStore)(nil)

func newPGGrants(pool *pgxpool.Pool, clock c.Clock) c.GrantStore {
	if clock == nil {
		clock = c.SystemClock{}
	}
	return &pgGrantStore{pool: pool, clock: clock}
}

func hashGrant(raw string) []byte {
	sum := sha256.Sum256([]byte(raw))
	return sum[:]
}

func (g *pgGrantStore) Issue(ctx context.Context, scope c.GrantScope, ttl time.Duration) (string, time.Time, error) {
	if !scope.Project.Valid() || !scope.Changeset.Valid() || scope.Target == "" {
		return "", time.Time{}, c.Errorf(c.CodeInvalidArgument, "invalid grant scope")
	}
	if ttl <= 0 {
		ttl = 5 * time.Minute
	}
	var rnd [16]byte
	if _, err := rand.Read(rnd[:]); err != nil {
		return "", time.Time{}, c.Errorf(c.CodeInternal, "generate grant")
	}
	raw := "grt_" + hex.EncodeToString(rnd[:])
	exp := g.clock.Now().Add(ttl).UTC()

	_, err := g.pool.Exec(ctx, `
		INSERT INTO grants (grant_hash, project_id, changeset_id, target_ref, approved_by, expires_at)
		VALUES ($1, $2, $3, $4, $5, $6)
	`, hashGrant(raw), string(scope.Project), string(scope.Changeset), scope.Target, string(scope.ApprovedBy), exp)
	if err != nil {
		return "", time.Time{}, c.Errorf(c.CodeInternal, "store grant")
	}
	return raw, exp, nil
}

func (g *pgGrantStore) Consume(ctx context.Context, scope c.GrantScope, rawToken string) error {
	if rawToken == "" {
		return c.Errorf(c.CodeDenied, "promote requires an approval grant")
	}
	now := g.clock.Now().UTC()
	tag, err := g.pool.Exec(ctx, `
		UPDATE grants
		SET consumed_at = $1
		WHERE grant_hash = $2
		  AND project_id = $3
		  AND changeset_id = $4
		  AND target_ref = $5
		  AND consumed_at IS NULL
		  AND expires_at > $1
	`, now, hashGrant(rawToken), string(scope.Project), string(scope.Changeset), scope.Target)
	if err != nil {
		return c.Errorf(c.CodeInternal, "consume grant")
	}
	if tag.RowsAffected() == 0 {
		return c.Errorf(c.CodeDenied, "invalid, expired, or already used grant")
	}
	return nil
}
