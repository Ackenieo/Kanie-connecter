-- 0005_machine_isolation.sql: per-machine project scoping and tool deny-lists.

ALTER TABLE machines
    ADD COLUMN IF NOT EXISTS allowed_projects TEXT[] NOT NULL DEFAULT '{}',
    ADD COLUMN IF NOT EXISTS denied_tools     TEXT[] NOT NULL DEFAULT '{}';
