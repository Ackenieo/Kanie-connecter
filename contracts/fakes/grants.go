package fakes

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"sync"
	"time"

	c "github.com/Ackenieo/ssrconnecter/contracts"
)

type storedGrant struct {
	scope   c.GrantScope
	expires time.Time
}

// GrantStore is an in-memory SHA-256 hashed contracts.GrantStore.
type GrantStore struct {
	mu     sync.Mutex
	clock  c.Clock
	grants map[string]storedGrant
}

var _ c.GrantStore = (*GrantStore)(nil)

func NewGrantStore(clock c.Clock) *GrantStore {
	if clock == nil {
		clock = c.SystemClock{}
	}
	return &GrantStore{
		clock:  clock,
		grants: map[string]storedGrant{},
	}
}

func hashGrant(raw string) string {
	sum := sha256.Sum256([]byte(raw))
	return hex.EncodeToString(sum[:])
}

func (g *GrantStore) Issue(_ context.Context, scope c.GrantScope, ttl time.Duration) (string, time.Time, error) {
	if !scope.Project.Valid() || !scope.Changeset.Valid() || scope.Target == "" {
		return "", time.Time{}, c.Errorf(c.CodeInvalidArgument, "invalid grant scope")
	}
	if ttl <= 0 {
		ttl = 5 * time.Minute
	}
	raw := "grt_" + randHex(16)
	exp := g.clock.Now().Add(ttl)
	g.mu.Lock()
	g.grants[hashGrant(raw)] = storedGrant{scope: scope, expires: exp}
	g.mu.Unlock()
	return raw, exp, nil
}

func (g *GrantStore) Consume(_ context.Context, scope c.GrantScope, rawToken string) error {
	if rawToken == "" {
		return c.Errorf(c.CodeDenied, "promote requires an approval grant")
	}
	key := hashGrant(rawToken)
	g.mu.Lock()
	rec, ok := g.grants[key]
	if ok {
		delete(g.grants, key)
	}
	g.mu.Unlock()
	if !ok {
		return c.Errorf(c.CodeDenied, "invalid or already used grant")
	}
	if g.clock.Now().After(rec.expires) {
		return c.Errorf(c.CodeDenied, "grant expired")
	}
	if rec.scope.Project != scope.Project || rec.scope.Changeset != scope.Changeset || rec.scope.Target != scope.Target {
		return c.Errorf(c.CodeDenied, "grant scope mismatch")
	}
	return nil
}
