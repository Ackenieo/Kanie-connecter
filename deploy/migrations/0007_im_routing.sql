-- 0007_im_routing.sql: Persistent IM routing state, per-machine client catalogs, and task client/model/effort fields.

ALTER TABLE tasks
    ADD COLUMN IF NOT EXISTS client TEXT NOT NULL DEFAULT '',
    ADD COLUMN IF NOT EXISTS model  TEXT NOT NULL DEFAULT '',
    ADD COLUMN IF NOT EXISTS effort TEXT NOT NULL DEFAULT '';

ALTER TABLE machines
    ADD COLUMN IF NOT EXISTS client_catalog JSONB NOT NULL DEFAULT '[]'::jsonb;

CREATE TABLE IF NOT EXISTS user_im_routing (
    user_id    TEXT PRIMARY KEY REFERENCES users(id) ON DELETE CASCADE,
    machine_id TEXT REFERENCES machines(id) ON DELETE SET NULL,
    client     TEXT NOT NULL DEFAULT '',
    model      TEXT NOT NULL DEFAULT '',
    effort     TEXT NOT NULL DEFAULT '',
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
