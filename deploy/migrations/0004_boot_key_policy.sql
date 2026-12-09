-- 0004_boot_key_policy.sql: per-user boot key IM distribution policy.
-- 'auto'  = only users who own a non-revoked machine that previously connected with a key file;
-- 'allow' = explicitly allowed by server admin;
-- 'deny'  = explicitly blocked by server admin even if they previously connected a machine.

ALTER TABLE users
    ADD COLUMN IF NOT EXISTS boot_key_policy TEXT NOT NULL DEFAULT 'auto'
    CHECK (boot_key_policy IN ('auto', 'allow', 'deny'));
