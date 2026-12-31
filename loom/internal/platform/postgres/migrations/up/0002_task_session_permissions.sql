CREATE TABLE IF NOT EXISTS task_session_permissions (
    owner_id uuid NOT NULL,
    task_id uuid NOT NULL,
    session_key text NOT NULL,
    agent_id uuid NOT NULL,
    instance_id uuid NOT NULL,
    instance_generation bigint NOT NULL,
    scopes jsonb NOT NULL,
    version bigint NOT NULL,
    status text NOT NULL,
    updated_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT task_session_permissions_owner_task_session_unique UNIQUE (owner_id, task_id, session_key)
);
