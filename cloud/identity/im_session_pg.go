package identity

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	c "github.com/machine-mesh/mesh/contracts"
)

type pgIMSessionStore struct {
	pool  *pgxpool.Pool
	clock c.Clock
}

var _ c.IMSessionStore = (*pgIMSessionStore)(nil)

// NewPostgresIMSessions returns a Postgres-backed contracts.IMSessionStore.
func NewPostgresIMSessions(pool *pgxpool.Pool, clock c.Clock) c.IMSessionStore {
	if clock == nil {
		clock = c.SystemClock{}
	}
	return &pgIMSessionStore{pool: pool, clock: clock}
}

func (s *pgIMSessionStore) GetActiveIMSession(ctx context.Context, userID c.UserID, machineID c.MachineID, client string) (c.IMSession, bool, error) {
	row := s.pool.QueryRow(ctx, `
		SELECT id, user_id, machine_id, client, project_id, provider_session_id,
		       state, turn_count, context_bytes, last_prompt, last_summary,
		       last_changeset, created_at, last_active_at, rotated_at
		FROM im_sessions
		WHERE user_id = $1 AND machine_id = $2 AND client = $3 AND state = 'active'
		LIMIT 1`,
		string(userID), string(machineID), client,
	)
	sess, err := scanIMSession(row)
	if errors.Is(err, pgx.ErrNoRows) {
		return c.IMSession{}, false, nil
	}
	if err != nil {
		return c.IMSession{}, false, c.Errorf(c.CodeInternal, "query active im session failed")
	}
	return sess, true, nil
}

func (s *pgIMSessionStore) GetIMSession(ctx context.Context, id c.IMSessionID) (c.IMSession, error) {
	row := s.pool.QueryRow(ctx, `
		SELECT id, user_id, machine_id, client, project_id, provider_session_id,
		       state, turn_count, context_bytes, last_prompt, last_summary,
		       last_changeset, created_at, last_active_at, rotated_at
		FROM im_sessions
		WHERE id = $1`,
		string(id),
	)
	sess, err := scanIMSession(row)
	if errors.Is(err, pgx.ErrNoRows) {
		return c.IMSession{}, c.Errorf(c.CodeNotFound, "im session %s not found", id)
	}
	if err != nil {
		return c.IMSession{}, c.Errorf(c.CodeInternal, "get im session failed")
	}
	return sess, nil
}

func (s *pgIMSessionStore) UpsertIMSession(ctx context.Context, sess c.IMSession) error {
	if sess.ID == "" {
		return c.Errorf(c.CodeInvalidArgument, "im session id required")
	}
	if sess.State == "" {
		sess.State = c.IMSessionActive
	}
	now := s.clock.Now().UTC()
	if sess.CreatedAt.IsZero() {
		sess.CreatedAt = now
	}
	if sess.LastActiveAt.IsZero() {
		sess.LastActiveAt = now
	}
	var rotatedAt *time.Time
	if !sess.RotatedAt.IsZero() {
		t := sess.RotatedAt.UTC()
		rotatedAt = &t
	}
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return c.Errorf(c.CodeInternal, "begin im session tx failed")
	}
	defer func() { _ = tx.Rollback(ctx) }()

	if sess.State == c.IMSessionActive {
		if _, err := tx.Exec(ctx, `
			UPDATE im_sessions
			SET state = 'rotated', rotated_at = $4
			WHERE user_id = $1 AND machine_id = $2 AND client = $3
			  AND state = 'active' AND id <> $5`,
			string(sess.UserID), string(sess.MachineID), sess.Client, now, string(sess.ID),
		); err != nil {
			return c.Errorf(c.CodeInternal, "rotate previous im session failed")
		}
	}
	if _, err := tx.Exec(ctx, `
		INSERT INTO im_sessions (
			id, user_id, machine_id, client, project_id, provider_session_id,
			state, turn_count, context_bytes, last_prompt, last_summary,
			last_changeset, created_at, last_active_at, rotated_at
		) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15)
		ON CONFLICT (id) DO UPDATE SET
			provider_session_id = EXCLUDED.provider_session_id,
			state               = EXCLUDED.state,
			turn_count          = EXCLUDED.turn_count,
			context_bytes       = EXCLUDED.context_bytes,
			last_prompt         = EXCLUDED.last_prompt,
			last_summary        = EXCLUDED.last_summary,
			last_changeset      = EXCLUDED.last_changeset,
			last_active_at      = EXCLUDED.last_active_at,
			rotated_at          = EXCLUDED.rotated_at`,
		string(sess.ID), string(sess.UserID), string(sess.MachineID), sess.Client,
		string(sess.ProjectID), sess.ProviderSessionID, sess.State,
		sess.TurnCount, sess.ContextBytes, sess.LastPrompt, sess.LastSummary,
		string(sess.LastChangeset), sess.CreatedAt.UTC(), sess.LastActiveAt.UTC(), rotatedAt,
	); err != nil {
		return c.Errorf(c.CodeInternal, "upsert im session failed")
	}
	if err := tx.Commit(ctx); err != nil {
		return c.Errorf(c.CodeInternal, "commit im session tx failed")
	}
	return nil
}

func (s *pgIMSessionStore) RotateIMSession(ctx context.Context, id c.IMSessionID, rotatedAt time.Time) error {
	if rotatedAt.IsZero() {
		rotatedAt = s.clock.Now()
	}
	tag, err := s.pool.Exec(ctx, `
		UPDATE im_sessions SET state = 'rotated', rotated_at = $2 WHERE id = $1`,
		string(id), rotatedAt.UTC(),
	)
	if err != nil {
		return c.Errorf(c.CodeInternal, "rotate im session failed")
	}
	if tag.RowsAffected() == 0 {
		return c.Errorf(c.CodeNotFound, "im session %s not found", id)
	}
	return nil
}

func (s *pgIMSessionStore) ListActiveIMSessions(ctx context.Context, limit int) ([]c.IMSession, error) {
	if limit <= 0 || limit > 200 {
		limit = 50
	}
	rows, err := s.pool.Query(ctx, `
		SELECT id, user_id, machine_id, client, project_id, provider_session_id,
		       state, turn_count, context_bytes, last_prompt, last_summary,
		       last_changeset, created_at, last_active_at, rotated_at
		FROM im_sessions
		WHERE state = 'active'
		ORDER BY last_active_at DESC
		LIMIT $1`,
		limit,
	)
	if err != nil {
		return nil, c.Errorf(c.CodeInternal, "list active im sessions failed")
	}
	defer rows.Close()

	var out []c.IMSession
	for rows.Next() {
		sess, err := scanIMSession(rows)
		if err != nil {
			return nil, c.Errorf(c.CodeInternal, "scan im session failed")
		}
		out = append(out, sess)
	}
	return out, rows.Err()
}

func scanIMSession(row pgx.Row) (c.IMSession, error) {
	var (
		id, uid, mid, proj, lastCS string
		rotatedAt                  *time.Time
		s                          c.IMSession
	)
	err := row.Scan(
		&id, &uid, &mid, &s.Client, &proj, &s.ProviderSessionID,
		&s.State, &s.TurnCount, &s.ContextBytes, &s.LastPrompt, &s.LastSummary,
		&lastCS, &s.CreatedAt, &s.LastActiveAt, &rotatedAt,
	)
	if err != nil {
		return c.IMSession{}, err
	}
	s.ID = c.IMSessionID(id)
	s.UserID = c.UserID(uid)
	s.MachineID = c.MachineID(mid)
	s.ProjectID = c.ProjectID(proj)
	s.LastChangeset = c.ChangesetID(lastCS)
	s.CreatedAt = s.CreatedAt.UTC()
	s.LastActiveAt = s.LastActiveAt.UTC()
	if rotatedAt != nil {
		s.RotatedAt = rotatedAt.UTC()
	}
	return s, nil
}
