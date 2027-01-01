CREATE TABLE IF NOT EXISTS hub_tokens (
    owner_id uuid NOT NULL,
    token_id uuid NOT NULL,
    agent_id uuid NOT NULL,
    credential_id uuid NOT NULL,
    token_hash text NOT NULL,
    scopes jsonb NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    revoked_at timestamptz,
    CONSTRAINT hub_tokens_owner_id_unique UNIQUE (owner_id, token_id),
    CONSTRAINT hub_tokens_hash_unique UNIQUE (token_hash),
    CONSTRAINT hub_tokens_credential_unique UNIQUE (owner_id, credential_id)
);
