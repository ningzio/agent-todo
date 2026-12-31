CREATE TABLE IF NOT EXISTS resource_owners (
    owner_id uuid NOT NULL,
    resource_domain text NOT NULL,
    isolation_ref text NOT NULL,
    CONSTRAINT resource_owners_domain_unique UNIQUE (resource_domain)
);
CREATE TABLE IF NOT EXISTS owner_freezes (
    owner_id uuid NOT NULL,
    reason text NOT NULL,
    CONSTRAINT owner_freezes_owner_unique UNIQUE (owner_id)
);
CREATE TABLE IF NOT EXISTS task_policies (
    owner_id uuid NOT NULL,
    task_id uuid NOT NULL,
    ceiling jsonb NOT NULL,
    repository text NOT NULL,
    base_oid text NOT NULL,
    evidence text NOT NULL,
    CONSTRAINT task_policies_task_unique UNIQUE (owner_id, task_id)
);
CREATE TABLE IF NOT EXISTS child_acceptances (
    owner_id uuid NOT NULL,
    parent_task_id uuid NOT NULL,
    round_id uuid NOT NULL,
    parent_generation bigint NOT NULL,
    graph_rev bigint NOT NULL,
    attempt_id uuid NOT NULL,
    list_digest text NOT NULL,
    children jsonb NOT NULL,
    manifest_digest text NOT NULL DEFAULT '',
    invalidated_at timestamptz,
    CONSTRAINT child_acceptances_attempt_unique UNIQUE (owner_id, attempt_id)
);
CREATE TABLE IF NOT EXISTS ref_issues (
    owner_id uuid NOT NULL,
    effect_id uuid NOT NULL,
    repository text NOT NULL,
    target_ref text NOT NULL,
    expected_old_oid text NOT NULL,
    issued_at timestamptz,
    CONSTRAINT ref_issues_effect_unique UNIQUE (owner_id, effect_id),
    CONSTRAINT ref_issues_step_unique UNIQUE (repository, target_ref, expected_old_oid)
);
CREATE TABLE IF NOT EXISTS supervisor_facts (
    owner_id uuid NOT NULL,
    evidence_ref text NOT NULL,
    operation text NOT NULL,
    observation jsonb NOT NULL,
    CONSTRAINT supervisor_facts_ref_unique UNIQUE (owner_id, operation, evidence_ref)
);
