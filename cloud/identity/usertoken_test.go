package identity_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"os"
	"strings"
	"testing"

	"github.com/Ackenieo/ssrconnecter/cloud/identity"
	c "github.com/Ackenieo/ssrconnecter/contracts"
	"github.com/Ackenieo/ssrconnecter/contracts/fakes"
)

func TestUserTokensInMemory(t *testing.T) {
	dir := identity.NewInMemory()
	runUserTokenChecks(t, dir)
}

func TestUserTokensPostgres(t *testing.T) {
	if os.Getenv("TEST_DATABASE_URL") == "" {
		t.Skip("TEST_DATABASE_URL not set")
	}
	pool := openTestPool(t)
	dir := identity.NewPostgres(pool, fakes.NewClock(), nil)
	ctx := context.Background()

	u, err := dir.CreateUser(ctx, "pg-alice", c.RoleMember)
	if err != nil {
		t.Fatal(err)
	}
	info, raw, err := dir.CreateUserToken(ctx, u.ID, "laptop")
	if err != nil {
		t.Fatal(err)
	}
	// Verify Postgres stores SHA-256 only, not plaintext.
	var storedHash []byte
	if err := pool.QueryRow(ctx, `SELECT token_hash FROM user_tokens WHERE id = $1`, info.ID).Scan(&storedHash); err != nil {
		t.Fatalf("query user_tokens: %v", err)
	}
	wantHash := sha256.Sum256([]byte(raw))
	if !bytes.Equal(storedHash, wantHash[:]) {
		t.Fatalf("stored hash mismatch: got %x want %x", storedHash, wantHash)
	}

	runUserTokenChecks(t, dir)
}

func runUserTokenChecks(t *testing.T, dir identity.Service) {
	t.Helper()
	ctx := context.Background()

	if _, _, err := dir.CreateUserToken(ctx, c.NewUserID(), "missing"); !c.IsCode(err, c.CodeNotFound) {
		t.Fatalf("expected CodeNotFound for missing user, got %v", err)
	}

	u, err := dir.CreateUser(ctx, "alice-ut", c.RoleMember)
	if err != nil {
		t.Fatal(err)
	}
	info, raw, err := dir.CreateUserToken(ctx, u.ID, "macbook")
	if err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(raw, "ut_") || !strings.HasPrefix(info.ID, "utk_") || info.UserID != u.ID {
		t.Fatalf("unexpected token response: info=%+v raw=%q", info, raw)
	}

	authed, err := dir.AuthenticateUser(ctx, raw)
	if err != nil || authed.ID != u.ID {
		t.Fatalf("AuthenticateUser: %+v err=%v", authed, err)
	}
	if _, err := dir.AuthenticateUser(ctx, "ut_unknown"); !c.IsCode(err, c.CodeUnauthenticated) {
		t.Fatalf("expected CodeUnauthenticated for unknown token, got %v", err)
	}

	list, err := dir.ListUserTokens(ctx, u.ID)
	if err != nil || len(list) != 1 || list[0].ID != info.ID {
		t.Fatalf("ListUserTokens: %+v err=%v", list, err)
	}

	if err := dir.RevokeUserToken(ctx, info.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := dir.AuthenticateUser(ctx, raw); !c.IsCode(err, c.CodeUnauthenticated) {
		t.Fatalf("expected CodeUnauthenticated after revoke, got %v", err)
	}
}
