-- 0011_edge_peer_policies.sql: Write-once machine Ed25519 public key pinning
-- and tamper-evident target-signed PeerPolicyManifest storage.

ALTER TABLE machines
    ADD COLUMN IF NOT EXISTS auth_pub_key BYTEA;

CREATE TABLE IF NOT EXISTS peer_policy_manifests (
    machine_id       TEXT PRIMARY KEY REFERENCES machines(id) ON DELETE CASCADE,
    pub_key          BYTEA NOT NULL,
    revision         BIGINT NOT NULL CHECK (revision >= 1),
    allow_same_owner BOOLEAN NOT NULL DEFAULT TRUE,
    manifest_json    JSONB NOT NULL,
    signature        BYTEA NOT NULL,
    issued_at        TIMESTAMPTZ NOT NULL,
    updated_at       TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_peer_policy_manifests_updated
    ON peer_policy_manifests (updated_at DESC);
