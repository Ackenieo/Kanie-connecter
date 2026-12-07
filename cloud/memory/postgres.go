package memory

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"unicode/utf8"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	c "github.com/Ackenieo/ssrconnecter/contracts"
)

const (
	defaultSearchLimit = 20
	compilePoolLimit   = 50
)

// Postgres implements contracts.Memory using PostgreSQL tsvector + pg_trgm.
type Postgres struct {
	pool  *pgxpool.Pool
	clock c.Clock
}

var _ c.Memory = (*Postgres)(nil)

// NewPostgres returns a Postgres-backed Memory store.
func NewPostgres(pool *pgxpool.Pool, clock c.Clock) c.Memory {
	if clock == nil {
		clock = c.SystemClock{}
	}
	return &Postgres{
		pool:  pool,
		clock: clock,
	}
}

func validScopeKind(kind c.MemoryScopeKind) bool {
	switch kind {
	case c.ScopeUser, c.ScopeMachine, c.ScopeProject:
		return true
	}
	return false
}

func validScope(s c.MemoryScope) bool {
	return validScopeKind(s.Kind) && s.Ref != ""
}

func truncateUTF8(s string, maxBytes int) string {
	if len(s) <= maxBytes {
		return s
	}
	if maxBytes <= 0 {
		return ""
	}
	n := maxBytes
	for n > 0 && maxBytes-n < utf8.UTFMax && !utf8.RuneStart(s[n]) {
		n--
	}
	if !utf8.RuneStart(s[n]) {
		return s[:maxBytes]
	}
	return s[:n]
}

func mapPGError(op string, err error) error {
	if err == nil {
		return nil
	}
	var ce *c.Error
	if errors.As(err, &ce) {
		return ce
	}
	if errors.Is(err, context.Canceled) {
		return c.Errorf(c.CodeCancelled, "%s: request cancelled", op)
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return c.Errorf(c.CodeUnavailable, "%s: database deadline exceeded", op)
	}
	if errors.Is(err, pgx.ErrNoRows) {
		return c.Errorf(c.CodeNotFound, "%s: record not found", op)
	}
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) {
		switch pgErr.Code {
		case "23505":
			return c.Errorf(c.CodeConflict, "%s: duplicate memory id", op)
		case "23503", "23514", "22P02":
			return c.Errorf(c.CodeInvalidArgument, "%s: invalid memory record", op)
		}
	}
	return c.Errorf(c.CodeInternal, "%s: database error", op)
}

func (p *Postgres) Write(ctx context.Context, e c.MemoryEntry) (c.MemoryID, error) {
	if p.pool == nil {
		return "", c.Errorf(c.CodeInternal, "memory.write: postgres pool is nil")
	}
	if !validScope(e.Scope) {
		return "", c.Errorf(c.CodeInvalidArgument, "invalid memory scope %q:%q", e.Scope.Kind, e.Scope.Ref)
	}
	if e.Text == "" {
		return "", c.Errorf(c.CodeInvalidArgument, "memory text is required")
	}
	if e.CreatedBy == "" {
		return "", c.Errorf(c.CodeInvalidArgument, "created_by is required")
	}

	text := truncateUTF8(e.Text, c.MaxMemoryEntryBytes)
	if text == "" {
		return "", c.Errorf(c.CodeInvalidArgument, "memory text is required")
	}

	id := e.ID
	if id == "" {
		id = c.NewMemoryID()
	}
	createdAt := e.CreatedAt
	if createdAt.IsZero() {
		createdAt = p.clock.Now()
	}
	createdAt = createdAt.UTC()

	tags := slices.Clone(e.Tags)
	if tags == nil {
		tags = []string{}
	}

	var sourceTask *string
	if e.SourceTask != "" {
		st := string(e.SourceTask)
		sourceTask = &st
	}

	const insertSQL = `
		INSERT INTO memories (
			id, scope_kind, scope_ref, text_body, tags,
			source_task, source_changeset, created_by, created_at
		) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)`

	_, err := p.pool.Exec(ctx, insertSQL,
		string(id),
		string(e.Scope.Kind),
		e.Scope.Ref,
		text,
		tags,
		sourceTask,
		string(e.SourceChangeset),
		string(e.CreatedBy),
		createdAt,
	)
	if err != nil {
		return "", mapPGError("memory.write", err)
	}
	return id, nil
}

func (p *Postgres) Search(ctx context.Context, q c.MemoryQuery) ([]c.MemoryEntry, error) {
	if p.pool == nil {
		return nil, c.Errorf(c.CodeInternal, "memory.search: postgres pool is nil")
	}
	if len(q.Scopes) == 0 {
		return []c.MemoryEntry{}, nil
	}

	kinds, refs, err := collectScopes(q.Scopes)
	if err != nil {
		return nil, err
	}

	limit := q.Limit
	if limit <= 0 {
		limit = defaultSearchLimit
	}

	queryText := strings.TrimSpace(q.Text)
	var rows pgx.Rows
	if queryText != "" {
		const searchMatchSQL = `
			SELECT id, scope_kind, scope_ref, text_body, tags,
			       COALESCE(source_task, ''), source_changeset, created_by, created_at
			FROM memories m
			WHERE (m.scope_kind, m.scope_ref) IN (
				SELECT kind, ref FROM unnest($1::text[], $2::text[]) AS s(kind, ref)
			)
			  AND (m.tsv @@ plainto_tsquery('simple', $3) OR similarity(m.text_body, $3) > 0.05)
			ORDER BY (ts_rank(m.tsv, plainto_tsquery('simple', $3)) + similarity(m.text_body, $3)) DESC,
			         m.created_at DESC
			LIMIT $4`
		rows, err = p.pool.Query(ctx, searchMatchSQL, kinds, refs, queryText, limit)
	} else {
		const searchRecentSQL = `
			SELECT id, scope_kind, scope_ref, text_body, tags,
			       COALESCE(source_task, ''), source_changeset, created_by, created_at
			FROM memories m
			WHERE (m.scope_kind, m.scope_ref) IN (
				SELECT kind, ref FROM unnest($1::text[], $2::text[]) AS s(kind, ref)
			)
			ORDER BY m.created_at DESC
			LIMIT $3`
		rows, err = p.pool.Query(ctx, searchRecentSQL, kinds, refs, limit)
	}
	if err != nil {
		return nil, mapPGError("memory.search", err)
	}
	defer rows.Close()

	return scanMemoryRows(rows)
}

func collectScopes(scopes []c.MemoryScope) ([]string, []string, error) {
	kinds := make([]string, 0, len(scopes))
	refs := make([]string, 0, len(scopes))
	seen := make(map[c.MemoryScope]struct{}, len(scopes))
	for _, s := range scopes {
		if !validScope(s) {
			return nil, nil, c.Errorf(c.CodeInvalidArgument, "invalid memory scope %q:%q", s.Kind, s.Ref)
		}
		if _, ok := seen[s]; ok {
			continue
		}
		seen[s] = struct{}{}
		kinds = append(kinds, string(s.Kind))
		refs = append(refs, s.Ref)
	}
	return kinds, refs, nil
}

func scanMemoryRows(rows pgx.Rows) ([]c.MemoryEntry, error) {
	var out []c.MemoryEntry
	for rows.Next() {
		var (
			id, kind, ref, text       string
			tags                      []string
			srcTask, srcCS, createdBy string
			entry                     c.MemoryEntry
		)
		if err := rows.Scan(
			&id, &kind, &ref, &text, &tags,
			&srcTask, &srcCS, &createdBy, &entry.CreatedAt,
		); err != nil {
			return nil, mapPGError("memory.search", err)
		}
		entry.ID = c.MemoryID(id)
		entry.Scope = c.MemoryScope{Kind: c.MemoryScopeKind(kind), Ref: ref}
		entry.Text = text
		entry.Tags = slices.Clone(tags)
		entry.SourceTask = c.TaskID(srcTask)
		entry.SourceChangeset = c.ChangesetID(srcCS)
		entry.CreatedBy = c.UserID(createdBy)
		out = append(out, entry)
	}
	if err := rows.Err(); err != nil {
		return nil, mapPGError("memory.search", err)
	}
	if out == nil {
		return []c.MemoryEntry{}, nil
	}
	return out, nil
}

func (p *Postgres) Compile(ctx context.Context, req c.BriefRequest) (c.Brief, error) {
	if p.pool == nil {
		return c.Brief{}, c.Errorf(c.CodeInternal, "memory.compile: postgres pool is nil")
	}
	budget := req.BudgetBytes
	if budget <= 0 {
		budget = c.DefaultBriefBudget
	}

	scopes := allowedBriefScopes(req)
	if len(scopes) == 0 {
		return c.Brief{}, nil
	}

	var matched []c.MemoryEntry
	if strings.TrimSpace(req.Task.Prompt) != "" {
		var err error
		matched, err = p.Search(ctx, c.MemoryQuery{
			Scopes: scopes,
			Text:   req.Task.Prompt,
			Limit:  compilePoolLimit,
		})
		if err != nil {
			return c.Brief{}, err
		}
	}

	recent, err := p.Search(ctx, c.MemoryQuery{
		Scopes: scopes,
		Limit:  compilePoolLimit,
	})
	if err != nil {
		return c.Brief{}, err
	}

	return buildBrief(budget, matched, recent), nil
}

func allowedBriefScopes(req c.BriefRequest) []c.MemoryScope {
	candidates := []c.MemoryScope{
		{Kind: c.ScopeUser, Ref: string(req.Task.CreatedBy)},
		{Kind: c.ScopeMachine, Ref: string(req.Machine)},
		{Kind: c.ScopeProject, Ref: string(req.Task.Project)},
	}
	scopes := make([]c.MemoryScope, 0, len(candidates))
	for _, s := range candidates {
		if s.Ref != "" {
			scopes = append(scopes, s)
		}
	}
	return scopes
}

func buildBrief(budget int, matched, recent []c.MemoryEntry) c.Brief {
	seen := make(map[c.MemoryID]bool, len(matched)+len(recent))
	var b strings.Builder
	var ids []c.MemoryID

	appendEntry := func(e c.MemoryEntry) {
		if seen[e.ID] {
			return
		}
		line := formatBriefLine(e)
		if b.Len()+len(line) > budget {
			return
		}
		seen[e.ID] = true
		b.WriteString(line)
		ids = append(ids, e.ID)
	}

	for _, e := range matched {
		appendEntry(e)
	}
	for _, e := range recent {
		appendEntry(e)
	}
	return c.Brief{Text: b.String(), Entries: ids}
}

func formatBriefLine(e c.MemoryEntry) string {
	if e.SourceChangeset != "" {
		return fmt.Sprintf("[%s:%s @%s] %s\n", e.Scope.Kind, e.ID, e.SourceChangeset, e.Text)
	}
	return fmt.Sprintf("[%s:%s] %s\n", e.Scope.Kind, e.ID, e.Text)
}

func (p *Postgres) Delete(ctx context.Context, id c.MemoryID, by c.User) error {
	if p.pool == nil {
		return c.Errorf(c.CodeInternal, "memory.delete: postgres pool is nil")
	}
	if by.Disabled {
		return c.Errorf(c.CodeDenied, "user %s is disabled", by.ID)
	}

	var createdBy string
	err := p.pool.QueryRow(ctx, `SELECT created_by FROM memories WHERE id = $1`, string(id)).Scan(&createdBy)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return c.Errorf(c.CodeNotFound, "memory %s not found", id)
		}
		return mapPGError("memory.delete", err)
	}

	if by.Role != c.RoleAdmin && string(by.ID) != createdBy {
		return c.Errorf(c.CodeDenied, "user %s cannot delete memory %s", by.ID, id)
	}

	tag, err := p.pool.Exec(ctx, `DELETE FROM memories WHERE id = $1`, string(id))
	if err != nil {
		return mapPGError("memory.delete", err)
	}
	if tag.RowsAffected() == 0 {
		return c.Errorf(c.CodeNotFound, "memory %s not found", id)
	}
	return nil
}
