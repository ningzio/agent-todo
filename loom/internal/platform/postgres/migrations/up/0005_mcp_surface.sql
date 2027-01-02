CREATE TABLE IF NOT EXISTS hub_agent_permissions (
    owner_id uuid NOT NULL,
    agent_id uuid NOT NULL,
    version bigint NOT NULL,
    scopes jsonb NOT NULL,
    updated_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT hub_agent_permissions_owner_agent_unique UNIQUE (owner_id, agent_id)
);
CREATE TABLE IF NOT EXISTS hub_idempotency (
    owner_id uuid NOT NULL,
    agent_id uuid NOT NULL,
    operation text NOT NULL,
    idempotency_key text NOT NULL,
    request_digest text NOT NULL,
    response jsonb,
    created_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT hub_idempotency_unique UNIQUE (owner_id, agent_id, operation, idempotency_key)
);
CREATE TABLE IF NOT EXISTS artifact_upload_sessions (
    owner_id uuid NOT NULL,
    agent_id uuid NOT NULL,
    upload_id uuid NOT NULL,
    media_type text NOT NULL,
    expected_size bigint NOT NULL,
    expected_sha256 text NOT NULL,
    data text NOT NULL DEFAULT '',
    artifact_id uuid,
    status text NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT artifact_upload_sessions_owner_upload_unique UNIQUE (owner_id, upload_id)
);
CREATE TABLE IF NOT EXISTS task_questions (
    owner_id uuid NOT NULL,
    question_id uuid NOT NULL,
    workflow_id uuid NOT NULL,
    task_id uuid NOT NULL,
    attempt_id uuid NOT NULL,
    fence bigint NOT NULL,
    kind text NOT NULL,
    body text NOT NULL,
    status text NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT task_questions_owner_question_unique UNIQUE (owner_id, question_id)
);
CREATE TABLE IF NOT EXISTS task_reviews (
    owner_id uuid NOT NULL,
    review_id uuid NOT NULL,
    task_id uuid NOT NULL,
    result_id uuid NOT NULL,
    reviewer_agent_id uuid NOT NULL,
    expected_revision bigint NOT NULL,
    decision text NOT NULL,
    reason text NOT NULL DEFAULT '',
    acceptance text NOT NULL DEFAULT '',
    created_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT task_reviews_owner_review_unique UNIQUE (owner_id, review_id)
);
CREATE INDEX IF NOT EXISTS hub_idempotency_created_idx ON hub_idempotency (owner_id, created_at);
CREATE INDEX IF NOT EXISTS task_questions_task_created_idx ON task_questions (owner_id, task_id, created_at);
