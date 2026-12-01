-- 0002_mvp.sql: MVP additions for single-use grants, schema migrations tracking,
-- and standalone Memory contract tests without pre-seeded user foreign keys.

CREATE TABLE IF NOT EXISTS schema_migrations (
    version    TEXT PRIMARY KEY,
    applied_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS grants (
    grant_hash   BYTEA PRIMARY KEY,
    project_id   TEXT NOT NULL,
    changeset_id TEXT NOT NULL,
    target_ref   TEXT NOT NULL,
    approved_by  TEXT NOT NULL DEFAULT '',
    expires_at   TIMESTAMPTZ NOT NULL,
    consumed_at  TIMESTAMPTZ
);

CREATE INDEX IF NOT EXISTS idx_grants_exp ON grants (expires_at);

-- contracttest.RunMemory generates synthetic UserIDs directly; keep CreatedBy
-- indexed as text rather than strictly FK-constrained to users(id).
ALTER TABLE memories DROP CONSTRAINT IF EXISTS memories_created_by_fkey;
