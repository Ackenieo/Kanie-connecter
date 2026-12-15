-- 0008_workflows.sql: User workflow preference specs, compiled hook pipelines, workflow runs, and task lineage.

ALTER TABLE tasks
    ADD COLUMN IF NOT EXISTS source           TEXT NOT NULL DEFAULT 'user',
    ADD COLUMN IF NOT EXISTS workflow_run_id  TEXT NOT NULL DEFAULT '',
    ADD COLUMN IF NOT EXISTS workflow_step_id TEXT NOT NULL DEFAULT '';

ALTER TABLE user_im_routing
    ADD COLUMN IF NOT EXISTS default_workflow TEXT NOT NULL DEFAULT '';

CREATE TABLE IF NOT EXISTS user_workflows (
    id            TEXT PRIMARY KEY,
    user_id       TEXT NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    name          TEXT NOT NULL,
    description   TEXT NOT NULL DEFAULT '',
    trigger_mode  TEXT NOT NULL DEFAULT 'manual',
    spec_json     JSONB NOT NULL,
    compiled_json JSONB NOT NULL,
    created_at    TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at    TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (user_id, name)
);

CREATE TABLE IF NOT EXISTS workflow_runs (
    id              TEXT PRIMARY KEY,
    workflow_id     TEXT NOT NULL REFERENCES user_workflows(id) ON DELETE CASCADE,
    workflow_name   TEXT NOT NULL,
    user_id         TEXT NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    project_id      TEXT NOT NULL,
    user_prompt     TEXT NOT NULL,
    state           TEXT NOT NULL,
    current_step    TEXT NOT NULL DEFAULT '',
    current_task_id TEXT NOT NULL DEFAULT '',
    step_count      INT NOT NULL DEFAULT 0,
    loop_count      INT NOT NULL DEFAULT 0,
    head_changeset  TEXT NOT NULL DEFAULT '',
    outputs_json    JSONB NOT NULL DEFAULT '{}'::jsonb,
    last_feedback   TEXT NOT NULL DEFAULT '',
    final_summary   TEXT NOT NULL DEFAULT '',
    error_text      TEXT NOT NULL DEFAULT '',
    created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_workflow_runs_user ON workflow_runs (user_id, created_at DESC);
CREATE INDEX IF NOT EXISTS idx_workflow_runs_task ON workflow_runs (current_task_id) WHERE current_task_id <> '';

CREATE TABLE IF NOT EXISTS workflow_step_runs (
    id          BIGSERIAL PRIMARY KEY,
    run_id      TEXT NOT NULL REFERENCES workflow_runs(id) ON DELETE CASCADE,
    seq         INT NOT NULL,
    step_id     TEXT NOT NULL,
    task_id     TEXT NOT NULL,
    machine_id  TEXT NOT NULL DEFAULT '',
    client      TEXT NOT NULL DEFAULT '',
    model       TEXT NOT NULL DEFAULT '',
    effort      TEXT NOT NULL DEFAULT '',
    state       TEXT NOT NULL,
    summary     TEXT NOT NULL DEFAULT '',
    changeset   TEXT NOT NULL DEFAULT '',
    verdict     TEXT NOT NULL DEFAULT '',
    feedback    TEXT NOT NULL DEFAULT '',
    started_at  TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    finished_at TIMESTAMPTZ
);

CREATE INDEX IF NOT EXISTS idx_workflow_step_runs_run ON workflow_step_runs (run_id, seq ASC);
