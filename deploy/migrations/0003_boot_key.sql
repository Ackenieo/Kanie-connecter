-- 0003_boot_key.sql: track previously connected machines and persisted IM chat
-- targets for ephemeral startup key distribution.

ALTER TABLE machines ADD COLUMN IF NOT EXISTS last_connected_at TIMESTAMPTZ;
ALTER TABLE im_bindings ADD COLUMN IF NOT EXISTS chat_id TEXT NOT NULL DEFAULT '';

-- Backfill last_connected_at for machines that already connected before this migration.
UPDATE machines m
SET last_connected_at = a.last_at
FROM (
    SELECT machine_id, MAX(at) AS last_at
    FROM audit_events
    WHERE kind = 'machine.connect' AND machine_id <> ''
    GROUP BY machine_id
) a
WHERE m.id = a.machine_id AND m.last_connected_at IS NULL;
