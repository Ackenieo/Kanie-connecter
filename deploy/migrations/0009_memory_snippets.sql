-- 0009_memory_snippets.sql: Task source lineage and per-user short-term LRU snippet memory (max 20m TTL).

ALTER TABLE tasks
    ADD COLUMN IF NOT EXISTS source TEXT NOT NULL DEFAULT 'user';

CREATE TABLE IF NOT EXISTS memory_snippets (
    id               TEXT PRIMARY KEY,
    user_id          TEXT NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    label            TEXT NOT NULL,
    title            TEXT NOT NULL DEFAULT '',
    summary          TEXT NOT NULL DEFAULT '',
    content          TEXT NOT NULL,
    content_bytes    INT NOT NULL,
    tags             TEXT[] NOT NULL DEFAULT '{}',
    source_client    TEXT NOT NULL DEFAULT '',
    source_session   TEXT NOT NULL DEFAULT '',
    created_at       TIMESTAMPTZ NOT NULL,
    last_accessed_at TIMESTAMPTZ NOT NULL,
    expires_at       TIMESTAMPTZ NOT NULL,
    hit_count        BIGINT NOT NULL DEFAULT 0,
    UNIQUE (user_id, label)
);

CREATE INDEX IF NOT EXISTS idx_memory_snippets_lru ON memory_snippets (user_id, last_accessed_at ASC);
CREATE INDEX IF NOT EXISTS idx_memory_snippets_exp ON memory_snippets (expires_at ASC);
