package memory

import (
	"context"
	"errors"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	c "github.com/machine-mesh/mesh/contracts"
)

// PostgresSnippets implements c.SnippetStore backed by PostgreSQL with atomic LRU eviction.
type PostgresSnippets struct {
	pool  *pgxpool.Pool
	clock c.Clock
}

// NewPostgresSnippets constructs a PostgreSQL-backed SnippetStore.
func NewPostgresSnippets(pool *pgxpool.Pool, clk c.Clock) (*PostgresSnippets, error) {
	if pool == nil {
		return nil, c.Errorf(c.CodeInvalidArgument, "postgres pool required")
	}
	if clk == nil {
		clk = realSnippetClock{}
	}
	return &PostgresSnippets{pool: pool, clock: clk}, nil
}

var _ c.SnippetStore = (*PostgresSnippets)(nil)

func (p *PostgresSnippets) Put(ctx context.Context, req c.SnippetPutRequest) (c.MemorySnippet, error) {
	norm, ttl, err := ValidateSnippetPut(req)
	if err != nil {
		return c.MemorySnippet{}, err
	}
	now := p.clock.Now().UTC()
	exp := now.Add(ttl)

	tx, err := p.pool.Begin(ctx)
	if err != nil {
		return c.MemorySnippet{}, c.Errorf(c.CodeInternal, "begin snippet put: %v", err)
	}
	defer tx.Rollback(ctx) //nolint:errcheck // rollback after commit is a no-op

	if _, err := tx.Exec(ctx, `DELETE FROM memory_snippets WHERE user_id = $1 AND expires_at <= $2`, string(norm.UserID), now); err != nil {
		return c.MemorySnippet{}, c.Errorf(c.CodeInternal, "purge expired snippets: %v", err)
	}

	tags := norm.Tags
	if tags == nil {
		tags = []string{}
	}
	var outID string
	err = tx.QueryRow(ctx, `
		INSERT INTO memory_snippets (
			id, user_id, label, title, summary, content, content_bytes, tags,
			source_client, source_session, created_at, last_accessed_at, expires_at, hit_count
		) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$11,$12,0)
		ON CONFLICT (user_id, label) DO UPDATE SET
			title = EXCLUDED.title,
			summary = EXCLUDED.summary,
			content = EXCLUDED.content,
			content_bytes = EXCLUDED.content_bytes,
			tags = EXCLUDED.tags,
			source_client = EXCLUDED.source_client,
			source_session = EXCLUDED.source_session,
			created_at = EXCLUDED.created_at,
			last_accessed_at = EXCLUDED.last_accessed_at,
			expires_at = EXCLUDED.expires_at,
			hit_count = 0
		RETURNING id`,
		string(c.NewSnippetID()), string(norm.UserID), norm.Label, norm.Title, norm.Summary,
		norm.Content, len(norm.Content), tags, norm.SourceClient, norm.SourceSession, now, exp,
	).Scan(&outID)
	if err != nil {
		return c.MemorySnippet{}, c.Errorf(c.CodeInternal, "upsert snippet: %v", err)
	}

	if err := enforcePostgresLRU(ctx, tx, norm.UserID, norm.Label); err != nil {
		return c.MemorySnippet{}, err
	}
	if err := tx.Commit(ctx); err != nil {
		return c.MemorySnippet{}, c.Errorf(c.CodeInternal, "commit snippet put: %v", err)
	}
	return c.MemorySnippet{
		ID:             c.SnippetID(outID),
		UserID:         norm.UserID,
		Label:          norm.Label,
		Title:          norm.Title,
		Summary:        norm.Summary,
		Content:        norm.Content,
		ContentBytes:   len(norm.Content),
		Tags:           norm.Tags,
		SourceClient:   norm.SourceClient,
		SourceSession:  norm.SourceSession,
		CreatedAt:      now,
		LastAccessedAt: now,
		ExpiresAt:      exp,
		HitCount:       0,
	}, nil
}

func enforcePostgresLRU(ctx context.Context, tx pgx.Tx, user c.UserID, keepLabel string) error {
	var totalCount, totalBytes int
	if err := tx.QueryRow(ctx, `
		SELECT COUNT(*), COALESCE(SUM(content_bytes), 0)
		FROM memory_snippets WHERE user_id = $1`, string(user)).Scan(&totalCount, &totalBytes); err != nil {
		return c.Errorf(c.CodeInternal, "count user snippets: %v", err)
	}
	if totalCount <= c.MaxSnippetsPerUser && totalBytes <= c.MaxSnippetTotalBytesPerUser {
		return nil
	}

	rows, err := tx.Query(ctx, `
		SELECT id, content_bytes FROM memory_snippets
		WHERE user_id = $1 AND label <> $2
		ORDER BY last_accessed_at ASC, id ASC`, string(user), keepLabel)
	if err != nil {
		return c.Errorf(c.CodeInternal, "query lru snippets: %v", err)
	}
	type victim struct {
		id    string
		bytes int
	}
	var toDelete []string
	for rows.Next() {
		var v victim
		if err := rows.Scan(&v.id, &v.bytes); err != nil {
			rows.Close()
			return c.Errorf(c.CodeInternal, "scan lru snippet: %v", err)
		}
		if totalCount <= c.MaxSnippetsPerUser && totalBytes <= c.MaxSnippetTotalBytesPerUser {
			break
		}
		toDelete = append(toDelete, v.id)
		totalCount--
		totalBytes -= v.bytes
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return c.Errorf(c.CodeInternal, "iterate lru snippets: %v", err)
	}
	rows.Close()

	if len(toDelete) > 0 {
		if _, err := tx.Exec(ctx, `DELETE FROM memory_snippets WHERE id = ANY($1)`, toDelete); err != nil {
			return c.Errorf(c.CodeInternal, "delete lru snippets: %v", err)
		}
	}
	return nil
}

func (p *PostgresSnippets) List(ctx context.Context, user c.UserID, tag string, limit int) ([]c.SnippetMeta, error) {
	if user == "" {
		return nil, c.Errorf(c.CodeInvalidArgument, "user_id required")
	}
	if limit <= 0 || limit > c.MaxSnippetsPerUser {
		limit = c.MaxSnippetsPerUser
	}
	now := p.clock.Now().UTC()
	rows, err := p.pool.Query(ctx, `
		SELECT id, label, title, summary, content_bytes, tags,
		       source_client, source_session, created_at, last_accessed_at, expires_at, hit_count
		FROM memory_snippets
		WHERE user_id = $1 AND expires_at > $2 AND ($3 = '' OR $3 = ANY(tags))
		ORDER BY last_accessed_at DESC, label ASC
		LIMIT $4`, string(user), now, strings.TrimSpace(tag), limit)
	if err != nil {
		return nil, c.Errorf(c.CodeInternal, "list snippets: %v", err)
	}
	defer rows.Close()

	var out []c.SnippetMeta
	for rows.Next() {
		var m c.SnippetMeta
		var id string
		if err := rows.Scan(&id, &m.Label, &m.Title, &m.Summary, &m.ContentBytes, &m.Tags,
			&m.SourceClient, &m.SourceSession, &m.CreatedAt, &m.LastAccessedAt, &m.ExpiresAt, &m.HitCount); err != nil {
			return nil, c.Errorf(c.CodeInternal, "scan snippet meta: %v", err)
		}
		m.ID = c.SnippetID(id)
		out = append(out, m)
	}
	if err := rows.Err(); err != nil {
		return nil, c.Errorf(c.CodeInternal, "iterate snippet meta: %v", err)
	}
	return out, nil
}

func (p *PostgresSnippets) Get(ctx context.Context, user c.UserID, label string) (c.MemorySnippet, error) {
	if user == "" {
		return c.MemorySnippet{}, c.Errorf(c.CodeInvalidArgument, "user_id required")
	}
	label = strings.TrimSpace(label)
	now := p.clock.Now().UTC()
	var snp c.MemorySnippet
	var id, uid string
	err := p.pool.QueryRow(ctx, `
		UPDATE memory_snippets
		SET last_accessed_at = $3, hit_count = hit_count + 1
		WHERE user_id = $1 AND label = $2 AND expires_at > $3
		RETURNING id, user_id, label, title, summary, content, content_bytes, tags,
		          source_client, source_session, created_at, last_accessed_at, expires_at, hit_count`,
		string(user), label, now).Scan(
		&id, &uid, &snp.Label, &snp.Title, &snp.Summary, &snp.Content, &snp.ContentBytes, &snp.Tags,
		&snp.SourceClient, &snp.SourceSession, &snp.CreatedAt, &snp.LastAccessedAt, &snp.ExpiresAt, &snp.HitCount,
	)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return c.MemorySnippet{}, c.Errorf(c.CodeNotFound, "snippet %q not found", label)
		}
		return c.MemorySnippet{}, c.Errorf(c.CodeInternal, "get snippet: %v", err)
	}
	snp.ID = c.SnippetID(id)
	snp.UserID = c.UserID(uid)
	return snp, nil
}

func (p *PostgresSnippets) GetByLabels(ctx context.Context, user c.UserID, labels []string) ([]c.MemorySnippet, error) {
	if user == "" {
		return nil, c.Errorf(c.CodeInvalidArgument, "user_id required")
	}
	seen := make(map[string]struct{}, len(labels))
	var out []c.MemorySnippet
	for _, raw := range labels {
		lbl := strings.TrimSpace(raw)
		if lbl == "" {
			continue
		}
		if _, dup := seen[lbl]; dup {
			continue
		}
		seen[lbl] = struct{}{}
		snp, err := p.Get(ctx, user, lbl)
		if err != nil {
			if c.IsCode(err, c.CodeNotFound) {
				continue
			}
			return nil, err
		}
		out = append(out, snp)
	}
	return out, nil
}

func (p *PostgresSnippets) Delete(ctx context.Context, user c.UserID, label string) error {
	if user == "" {
		return c.Errorf(c.CodeInvalidArgument, "user_id required")
	}
	tag, err := p.pool.Exec(ctx, `
		DELETE FROM memory_snippets WHERE user_id = $1 AND label = $2 AND expires_at > $3`,
		string(user), strings.TrimSpace(label), p.clock.Now().UTC())
	if err != nil {
		return c.Errorf(c.CodeInternal, "delete snippet: %v", err)
	}
	if tag.RowsAffected() == 0 {
		return c.Errorf(c.CodeNotFound, "snippet %q not found", label)
	}
	return nil
}

func (p *PostgresSnippets) SweepExpired(ctx context.Context) (int64, error) {
	tag, err := p.pool.Exec(ctx, `DELETE FROM memory_snippets WHERE expires_at <= $1`, p.clock.Now().UTC())
	if err != nil {
		return 0, c.Errorf(c.CodeInternal, "sweep expired snippets: %v", err)
	}
	return tag.RowsAffected(), nil
}
