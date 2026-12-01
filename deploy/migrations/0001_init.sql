-- 0001_init.sql: Machine Mesh Postgres schema (tuned for 2C2G / 50-user team)
-- Requires PostgreSQL 15+. Zero vector extensions; uses tsvector + pg_trgm.

CREATE EXTENSION IF NOT EXISTS pg_trgm;

CREATE TABLE users (
    id          TEXT PRIMARY KEY,
    name        TEXT NOT NULL,
    role        TEXT NOT NULL CHECK (role IN ('admin', 'member', 'viewer')),
    disabled    BOOLEAN NOT NULL DEFAULT FALSE,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE im_bindings (
    platform    TEXT NOT NULL,
    im_user_id  TEXT NOT NULL,
    user_id     TEXT NOT NULL REFERENCES users(id),
    bound_at    TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (platform, im_user_id)
);

CREATE TABLE bind_codes (
    code_hash   BYTEA PRIMARY KEY,
    user_id     TEXT NOT NULL REFERENCES users(id),
    expires_at  TIMESTAMPTZ NOT NULL
);

CREATE TABLE machines (
    id           TEXT PRIMARY KEY,
    name         TEXT NOT NULL,
    owner_id     TEXT NOT NULL REFERENCES users(id),
    token_hash   BYTEA NOT NULL UNIQUE,
    shared       BOOLEAN NOT NULL DEFAULT FALSE,
    dispatchers  TEXT[] NOT NULL DEFAULT '{}',
    capabilities TEXT[] NOT NULL DEFAULT '{}',
    tools        TEXT[] NOT NULL DEFAULT '{}',
    revoked      BOOLEAN NOT NULL DEFAULT FALSE,
    created_at   TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE peer_rules (
    from_machine TEXT NOT NULL REFERENCES machines(id),
    to_machine   TEXT NOT NULL REFERENCES machines(id),
    tools        TEXT[] NOT NULL,
    PRIMARY KEY (from_machine, to_machine)
);

CREATE TABLE tasks (
    id              TEXT PRIMARY KEY,
    parent_id       TEXT REFERENCES tasks(id),
    retry_of        TEXT REFERENCES tasks(id),
    depth           INT NOT NULL DEFAULT 0 CHECK (depth BETWEEN 0 AND 1),
    created_by      TEXT NOT NULL REFERENCES users(id),
    project_id      TEXT NOT NULL,
    prompt          TEXT NOT NULL,
    target_machine  TEXT REFERENCES machines(id),
    required_caps   TEXT[] NOT NULL DEFAULT '{}',
    assigned        TEXT REFERENCES machines(id),
    base_changeset  TEXT NOT NULL DEFAULT '',
    head_changeset  TEXT NOT NULL DEFAULT '',
    state           TEXT NOT NULL CHECK (state IN (
        'queued','leased','running','delegated','awaiting_confirm',
        'succeeded','failed','cancelled','outcome_unknown'
    )),
    lease_holder    TEXT REFERENCES machines(id),
    lease_epoch     BIGINT NOT NULL DEFAULT 0,
    lease_expires   TIMESTAMPTZ,
    result_json     JSONB,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- Hot indexes for SKIP LOCKED offers, user quota checks, and lease sweeps.
CREATE INDEX idx_tasks_queued ON tasks (created_at) WHERE state = 'queued';
CREATE INDEX idx_tasks_user_active ON tasks (created_by)
    WHERE depth = 0 AND state NOT IN ('succeeded','failed','cancelled','outcome_unknown');
CREATE INDEX idx_tasks_lease_exp ON tasks (lease_expires)
    WHERE lease_expires IS NOT NULL;

CREATE TABLE task_events (
    id         BIGSERIAL PRIMARY KEY,
    task_id    TEXT NOT NULL REFERENCES tasks(id) ON DELETE CASCADE,
    epoch      BIGINT NOT NULL,
    seq        BIGINT NOT NULL,
    kind       TEXT NOT NULL,
    at         TIMESTAMPTZ NOT NULL,
    text_body  TEXT NOT NULL DEFAULT '',
    data_json  JSONB,
    UNIQUE (task_id, epoch, seq)
);

CREATE TABLE memories (
    id               TEXT PRIMARY KEY,
    scope_kind       TEXT NOT NULL CHECK (scope_kind IN ('user','machine','project')),
    scope_ref        TEXT NOT NULL,
    text_body        TEXT NOT NULL,
    tags             TEXT[] NOT NULL DEFAULT '{}',
    source_task      TEXT,
    source_changeset TEXT NOT NULL DEFAULT '',
    created_by       TEXT NOT NULL REFERENCES users(id),
    created_at       TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    tsv              TSVECTOR NOT NULL DEFAULT ''::tsvector
);

CREATE OR REPLACE FUNCTION memories_tsv_update() RETURNS TRIGGER AS $$
BEGIN
    NEW.tsv := to_tsvector('simple', coalesce(NEW.text_body, '') || ' ' || coalesce(array_to_string(NEW.tags, ' '), ''));
    RETURN NEW;
END
$$ LANGUAGE plpgsql;

CREATE TRIGGER trg_memories_tsv
    BEFORE INSERT OR UPDATE OF text_body, tags ON memories
    FOR EACH ROW EXECUTE FUNCTION memories_tsv_update();

CREATE INDEX idx_memories_scope ON memories (scope_kind, scope_ref, created_at DESC);
CREATE INDEX idx_memories_tsv   ON memories USING GIN (tsv);
CREATE INDEX idx_memories_trgm  ON memories USING GIN (text_body gin_trgm_ops);

-- Append-only partitioned audit table; old months are dropped out of band.
CREATE TABLE audit_events (
    id           TEXT NOT NULL,
    at           TIMESTAMPTZ NOT NULL,
    kind         TEXT NOT NULL,
    actor        TEXT NOT NULL,
    on_behalf_of TEXT NOT NULL DEFAULT '',
    task_id      TEXT NOT NULL DEFAULT '',
    machine_id   TEXT NOT NULL DEFAULT '',
    target_id    TEXT NOT NULL DEFAULT '',
    tool         TEXT NOT NULL DEFAULT '',
    tool_call_id TEXT NOT NULL DEFAULT '',
    allowed      BOOLEAN NOT NULL,
    code         TEXT NOT NULL DEFAULT '',
    detail       TEXT NOT NULL DEFAULT '',
    PRIMARY KEY (at, id)
) PARTITION BY RANGE (at);

CREATE TABLE audit_events_default PARTITION OF audit_events DEFAULT;
