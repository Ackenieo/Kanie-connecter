package identity

import (
	"context"
	"errors"

	c "github.com/Ackenieo/ssrconnecter/contracts"
	"github.com/jackc/pgx/v5"
)

var _ c.UserTokenStore = (*postgresStore)(nil)

func (s *postgresStore) CreateUserToken(ctx context.Context, user c.UserID, name string) (c.UserTokenInfo, string, error) {
	idHex, err := randomHex(12)
	if err != nil {
		return c.UserTokenInfo{}, "", err
	}
	tokHex, err := randomHex(24)
	if err != nil {
		return c.UserTokenInfo{}, "", err
	}
	id := "utk_" + idHex
	raw := "ut_" + tokHex
	now := s.clock.Now()

	_, err = s.pool.Exec(ctx,
		`INSERT INTO user_tokens (id, user_id, name, token_hash, revoked, created_at)
		 VALUES ($1, $2, $3, $4, FALSE, $5)`,
		id, string(user), name, sha256Sum(raw), now,
	)
	if err != nil {
		if isForeignKeyViolation(err) {
			return c.UserTokenInfo{}, "", c.Errorf(c.CodeNotFound, "user %s", user)
		}
		return c.UserTokenInfo{}, "", c.Errorf(c.CodeInternal, "create user token failed")
	}
	return c.UserTokenInfo{
		ID:        id,
		UserID:    user,
		Name:      name,
		CreatedAt: now,
	}, raw, nil
}

func (s *postgresStore) AuthenticateUser(ctx context.Context, rawToken string) (c.User, error) {
	if rawToken == "" {
		return c.User{}, c.Errorf(c.CodeUnauthenticated, "invalid user token")
	}
	var (
		u       c.User
		revoked bool
	)
	err := s.pool.QueryRow(ctx,
		`SELECT u.id, u.name, u.role, u.disabled, t.revoked
		 FROM user_tokens t
		 JOIN users u ON u.id = t.user_id
		 WHERE t.token_hash = $1`,
		sha256Sum(rawToken),
	).Scan(&u.ID, &u.Name, &u.Role, &u.Disabled, &revoked)
	if errors.Is(err, pgx.ErrNoRows) || revoked {
		return c.User{}, c.Errorf(c.CodeUnauthenticated, "invalid user token")
	}
	if err != nil {
		return c.User{}, c.Errorf(c.CodeInternal, "authenticate user token failed")
	}
	if u.Disabled {
		return c.User{}, c.Errorf(c.CodeDenied, "user is disabled")
	}
	return u, nil
}

func (s *postgresStore) ListUserTokens(ctx context.Context, user c.UserID) ([]c.UserTokenInfo, error) {
	if _, err := s.User(ctx, user); err != nil {
		return nil, err
	}
	rows, err := s.pool.Query(ctx,
		`SELECT id, user_id, name, revoked, created_at
		 FROM user_tokens
		 WHERE user_id = $1
		 ORDER BY created_at DESC, id DESC`,
		string(user),
	)
	if err != nil {
		return nil, c.Errorf(c.CodeInternal, "list user tokens failed")
	}
	defer rows.Close()

	var out []c.UserTokenInfo
	for rows.Next() {
		var info c.UserTokenInfo
		if err := rows.Scan(&info.ID, &info.UserID, &info.Name, &info.Revoked, &info.CreatedAt); err != nil {
			return nil, c.Errorf(c.CodeInternal, "scan user token failed")
		}
		out = append(out, info)
	}
	if err := rows.Err(); err != nil {
		return nil, c.Errorf(c.CodeInternal, "iterate user tokens failed")
	}
	return out, nil
}

func (s *postgresStore) RevokeUserToken(ctx context.Context, tokenID string) error {
	tag, err := s.pool.Exec(ctx,
		`UPDATE user_tokens SET revoked = TRUE WHERE id = $1`,
		tokenID,
	)
	if err != nil {
		return c.Errorf(c.CodeInternal, "revoke user token failed")
	}
	if tag.RowsAffected() == 0 {
		return c.Errorf(c.CodeNotFound, "user token %s", tokenID)
	}
	return nil
}
