-- 0010_im_sessions.sql: Persistent IM conversation sessions and resume/context fields on tasks.

ALTER TABLE tasks
    ADD COLUMN IF NOT EXISTS im_session_id     TEXT NOT NULL DEFAULT '',
    ADD COLUMN IF NOT EXISTS resume_session_id TEXT NOT NULL DEFAULT '',
    ADD COLUMN IF NOT EXISTS injected_context  TEXT NOT NULL DEFAULT '';

CREATE TABLE IF NOT EXISTS im_sessions (
    id                  TEXT PRIMARY KEY,
    user_id             TEXT NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    machine_id          TEXT NOT NULL DEFAULT '',
    client              TEXT NOT NULL DEFAULT '',
    project_id          TEXT NOT NULL,
    provider_session_id TEXT NOT NULL DEFAULT '',
    state               TEXT NOT NULL DEFAULT 'active' CHECK (state IN ('active', 'rotated')),
    turn_count          INT NOT NULL DEFAULT 0,
    context_bytes       INT NOT NULL DEFAULT 0,
    last_prompt         TEXT NOT NULL DEFAULT '',
    last_summary        TEXT NOT NULL DEFAULT '',
    last_changeset      TEXT NOT NULL DEFAULT '',
    created_at          TIMESTAMPTZ NOT NULL,
    last_active_at      TIMESTAMPTZ NOT NULL,
    rotated_at          TIMESTAMPTZ
);

CREATE UNIQUE INDEX IF NOT EXISTS idx_im_sessions_active_key
    ON im_sessions (user_id, machine_id, client)
    WHERE state = 'active';

CREATE INDEX IF NOT EXISTS idx_im_sessions_active_time
    ON im_sessions (last_active_at DESC)
    WHERE state = 'active';
