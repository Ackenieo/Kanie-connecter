CREATE TABLE IF NOT EXISTS transfers (
  id                  TEXT PRIMARY KEY,
  sha256              TEXT NOT NULL DEFAULT '',
  size                BIGINT NOT NULL DEFAULT 0,
  received            BIGINT NOT NULL DEFAULT 0,
  file_name           TEXT NOT NULL DEFAULT '',
  from_machine        TEXT NOT NULL DEFAULT '',
  to_machine          TEXT NOT NULL DEFAULT '',
  created_by          TEXT NOT NULL DEFAULT '',
  dst_path            TEXT NOT NULL DEFAULT '',
  upload_grant_hash   BYTEA,
  download_grant_hash BYTEA,
  grant_expires_at    TIMESTAMPTZ NOT NULL,
  state               TEXT NOT NULL DEFAULT 'pending',
  created_at          TIMESTAMPTZ NOT NULL DEFAULT now(),
  expires_at          TIMESTAMPTZ NOT NULL
);

CREATE INDEX IF NOT EXISTS transfers_expires_idx ON transfers(expires_at);
CREATE INDEX IF NOT EXISTS transfers_user_idx ON transfers(created_by, created_at DESC);
