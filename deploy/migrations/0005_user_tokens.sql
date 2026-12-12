CREATE TABLE IF NOT EXISTS user_tokens (
  id         TEXT PRIMARY KEY,
  user_id    TEXT NOT NULL REFERENCES users(id) ON DELETE CASCADE,
  name       TEXT NOT NULL DEFAULT '',
  token_hash BYTEA NOT NULL UNIQUE,
  revoked    BOOLEAN NOT NULL DEFAULT FALSE,
  created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS user_tokens_user_idx ON user_tokens(user_id) WHERE NOT revoked;
