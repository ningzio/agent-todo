CREATE TABLE IF NOT EXISTS agents (
    owner_id uuid NOT NULL,
    agent_id uuid NOT NULL,
    display_name text NOT NULL,
    current_card_version bigint NOT NULL DEFAULT 1,
    status text NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT agents_owner_agent_unique UNIQUE (owner_id, agent_id)
);

CREATE TABLE IF NOT EXISTS agent_cards (
    owner_id uuid NOT NULL,
    agent_id uuid NOT NULL,
    card_version bigint NOT NULL,
    name text NOT NULL,
    description text NOT NULL DEFAULT '',
    card_summary text NOT NULL DEFAULT '',
    permissions_ref text NOT NULL DEFAULT '',
    skills jsonb NOT NULL,
    capabilities jsonb NOT NULL,
    slot_capacity bigint NOT NULL DEFAULT 0,
    endpoint_capabilities jsonb NOT NULL DEFAULT '[]',
    created_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT agent_cards_owner_agent_version_unique UNIQUE (owner_id, agent_id, card_version)
);

CREATE TABLE IF NOT EXISTS agent_instances (
    owner_id uuid NOT NULL,
    agent_id uuid NOT NULL,
    instance_id uuid NOT NULL,
    generation bigint NOT NULL,
    status text NOT NULL,
    resource_domain text NOT NULL,
    registered_at timestamptz NOT NULL DEFAULT now(),
    expires_at timestamptz,
    CONSTRAINT agent_instances_owner_agent_instance_unique UNIQUE (owner_id, agent_id, instance_id),
    CONSTRAINT agent_instances_owner_instance_generation_unique UNIQUE (owner_id, instance_id, generation)
);

CREATE TABLE IF NOT EXISTS grants (
    owner_id uuid NOT NULL,
    grant_id uuid NOT NULL,
    project_id uuid NOT NULL,
    workflow_id uuid,
    subject_key text NOT NULL,
    scope_key text NOT NULL,
    actions jsonb NOT NULL,
    generation bigint NOT NULL,
    version bigint NOT NULL,
    status text NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT grants_owner_id_unique UNIQUE (owner_id, grant_id),
    CONSTRAINT grants_owner_subject_scope_unique UNIQUE (owner_id, subject_key, scope_key)
);

CREATE TABLE IF NOT EXISTS credential_ceilings (
    owner_id uuid NOT NULL,
    credential_id uuid NOT NULL,
    issuer_ref text NOT NULL,
    subject_key text NOT NULL,
    scopes jsonb NOT NULL,
    version bigint NOT NULL,
    status text NOT NULL,
    expires_at timestamptz,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT credential_ceilings_owner_credential_unique UNIQUE (owner_id, credential_id)
);

CREATE TABLE IF NOT EXISTS auth_guards (
    owner_id uuid NOT NULL,
    auth_scope_key text NOT NULL,
    generation bigint NOT NULL DEFAULT 0,
    updated_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT auth_guards_owner_scope_unique UNIQUE (owner_id, auth_scope_key)
);

CREATE TABLE IF NOT EXISTS assignments (
    owner_id uuid NOT NULL,
    dispatch_id uuid NOT NULL,
    project_id uuid NOT NULL,
    workflow_id uuid NOT NULL,
    task_id uuid NOT NULL,
    generation bigint NOT NULL,
    round_id uuid,
    graph_rev bigint NOT NULL,
    agent_id uuid NOT NULL,
    instance_binding_key text NOT NULL,
    recovery_epoch text NOT NULL,
    dispatch_expires_at timestamptz NOT NULL,
    status text NOT NULL,
    authorization_binding jsonb NOT NULL,
    claim_lease_id uuid,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT assignments_owner_dispatch_unique UNIQUE (owner_id, dispatch_id)
);

CREATE TABLE IF NOT EXISTS subscriptions (
    owner_id uuid NOT NULL,
    subscription_id uuid NOT NULL,
    binding_key text NOT NULL,
    agent_id uuid NOT NULL,
    instance_binding_key text NOT NULL,
    filters jsonb NOT NULL,
    revision bigint NOT NULL,
    expires_at timestamptz NOT NULL,
    status text NOT NULL,
    target_ref text NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT subscriptions_owner_id_unique UNIQUE (owner_id, subscription_id)
);

CREATE TABLE IF NOT EXISTS subscription_bindings (
    owner_id uuid NOT NULL,
    binding_key text NOT NULL,
    current_subscription_id uuid NOT NULL,
    revision bigint NOT NULL,
    updated_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT subscription_bindings_owner_binding_unique UNIQUE (owner_id, binding_key),
    CONSTRAINT subscription_bindings_owner_current_subscription_unique UNIQUE (owner_id, current_subscription_id)
);

CREATE TABLE IF NOT EXISTS workflows (
    owner_id uuid NOT NULL,
    workflow_id uuid NOT NULL,
    project_id uuid NOT NULL,
    status text NOT NULL,
    graph_rev bigint NOT NULL DEFAULT 1,
    final_task_id uuid,
    node_count bigint NOT NULL DEFAULT 0,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT workflows_owner_workflow_unique UNIQUE (owner_id, workflow_id)
);

CREATE TABLE IF NOT EXISTS task_defs (
    owner_id uuid NOT NULL,
    task_id uuid NOT NULL,
    definition_rev bigint NOT NULL,
    workflow_id uuid NOT NULL,
    task_type text NOT NULL,
    brief jsonb NOT NULL,
    acceptance jsonb NOT NULL,
    pin jsonb NOT NULL DEFAULT '{}',
    budget jsonb NOT NULL DEFAULT '{}',
    allow_expand boolean NOT NULL DEFAULT true,
    capability_requirements jsonb NOT NULL DEFAULT '[]',
    created_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT task_defs_owner_task_revision_unique UNIQUE (owner_id, task_id, definition_rev)
);

CREATE TABLE IF NOT EXISTS task_edges (
    owner_id uuid NOT NULL,
    workflow_id uuid NOT NULL,
    edge_id uuid NOT NULL,
    graph_rev bigint NOT NULL,
    parent_task_id uuid NOT NULL,
    child_task_id uuid NOT NULL,
    binding_policy jsonb NOT NULL DEFAULT '{}',
    created_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT task_edges_owner_workflow_edge_revision_unique UNIQUE (owner_id, workflow_id, edge_id, graph_rev)
);

CREATE TABLE IF NOT EXISTS tasks (
    owner_id uuid NOT NULL,
    task_id uuid NOT NULL,
    workflow_id uuid NOT NULL,
    parent_task_id uuid,
    round_id uuid,
    status text NOT NULL,
    generation bigint NOT NULL DEFAULT 1,
    definition_rev bigint NOT NULL,
    fence bigint NOT NULL DEFAULT 0,
    execution_failure_count bigint NOT NULL DEFAULT 0,
    current_dispatch_id uuid,
    current_dispatch_generation bigint,
    claim_lease_id uuid,
    active_lease_id uuid,
    current_result_id uuid,
    blocked_by jsonb NOT NULL DEFAULT '[]',
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT tasks_owner_task_unique UNIQUE (owner_id, task_id)
);

CREATE TABLE IF NOT EXISTS child_rounds (
    owner_id uuid NOT NULL,
    parent_task_id uuid NOT NULL,
    round_no bigint NOT NULL,
    round_id uuid NOT NULL,
    graph_rev bigint NOT NULL,
    status text NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT child_rounds_owner_parent_number_unique UNIQUE (owner_id, parent_task_id, round_no),
    CONSTRAINT child_rounds_owner_round_unique UNIQUE (owner_id, round_id)
);

CREATE TABLE IF NOT EXISTS input_bindings (
    owner_id uuid NOT NULL,
    task_id uuid NOT NULL,
    generation bigint NOT NULL,
    edge_id uuid NOT NULL,
    binding_status text NOT NULL,
    result_id uuid,
    result_version bigint,
    result_digest text,
    updated_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT input_bindings_owner_task_generation_edge_unique UNIQUE (owner_id, task_id, generation, edge_id)
);

CREATE TABLE IF NOT EXISTS parent_yields (
    owner_id uuid NOT NULL,
    parent_task_id uuid NOT NULL,
    parent_generation bigint NOT NULL,
    round_id uuid NOT NULL,
    yield_no bigint NOT NULL,
    expand_receipt jsonb NOT NULL,
    status text NOT NULL,
    consumed_attempt_id uuid,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT parent_yields_owner_parent_generation_round_yield_unique UNIQUE (owner_id, parent_task_id, parent_generation, round_id, yield_no)
);

CREATE TABLE IF NOT EXISTS integrations (
    owner_id uuid NOT NULL,
    parent_task_id uuid NOT NULL,
    round_id uuid NOT NULL,
    integration_generation bigint NOT NULL,
    project_id uuid NOT NULL,
    parent_generation bigint NOT NULL,
    graph_rev bigint NOT NULL,
    round_base text NOT NULL,
    manifest_digest text NOT NULL,
    recovery_epoch text NOT NULL,
    status text NOT NULL,
    executor_attempt_id uuid,
    executor_fence bigint,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT integrations_owner_parent_round_generation_unique UNIQUE (owner_id, parent_task_id, round_id, integration_generation)
);

CREATE TABLE IF NOT EXISTS integration_items (
    owner_id uuid NOT NULL,
    parent_task_id uuid NOT NULL,
    round_id uuid NOT NULL,
    integration_generation bigint NOT NULL,
    ordinal bigint NOT NULL,
    task_id uuid NOT NULL,
    task_generation bigint NOT NULL,
    result_id uuid NOT NULL,
    result_version bigint NOT NULL,
    input_digest text NOT NULL,
    base_oid text NOT NULL,
    head_oid text NOT NULL,
    dependencies jsonb NOT NULL DEFAULT '[]',
    reuse_evidence jsonb NOT NULL DEFAULT '{}',
    created_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT integration_items_owner_scope_ordinal_unique UNIQUE (owner_id, parent_task_id, round_id, integration_generation, ordinal)
);

CREATE TABLE IF NOT EXISTS integration_steps (
    owner_id uuid NOT NULL,
    parent_task_id uuid NOT NULL,
    round_id uuid NOT NULL,
    integration_generation bigint NOT NULL,
    ordinal bigint NOT NULL,
    step_no bigint NOT NULL,
    expected_old_oid text NOT NULL,
    source_head_oid text NOT NULL,
    integrated_oid text,
    effect_id uuid NOT NULL,
    status text NOT NULL,
    receipt jsonb NOT NULL DEFAULT '{}',
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT integration_steps_owner_scope_ordinal_unique UNIQUE (owner_id, parent_task_id, round_id, integration_generation, ordinal)
);

CREATE TABLE IF NOT EXISTS inputs (
    owner_id uuid NOT NULL,
    input_id uuid NOT NULL,
    task_id uuid NOT NULL,
    generation bigint NOT NULL,
    definition_rev bigint NOT NULL,
    payload jsonb NOT NULL,
    digest text NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT inputs_owner_input_unique UNIQUE (owner_id, input_id),
    CONSTRAINT inputs_owner_task_generation_unique UNIQUE (owner_id, task_id, generation)
);

CREATE TABLE IF NOT EXISTS attempts (
    owner_id uuid NOT NULL,
    attempt_id uuid NOT NULL,
    task_id uuid NOT NULL,
    generation bigint NOT NULL,
    fence bigint NOT NULL,
    input_id uuid NOT NULL,
    agent_id uuid NOT NULL,
    card_version bigint NOT NULL,
    instance_id uuid NOT NULL,
    instance_generation bigint NOT NULL,
    launch_id uuid NOT NULL,
    status text NOT NULL,
    claimed_at timestamptz NOT NULL DEFAULT now(),
    started_at timestamptz,
    exit_diagnostic jsonb NOT NULL DEFAULT '{}',
    CONSTRAINT attempts_owner_attempt_unique UNIQUE (owner_id, attempt_id),
    CONSTRAINT attempts_owner_task_fence_unique UNIQUE (owner_id, task_id, fence),
    CONSTRAINT attempts_owner_launch_unique UNIQUE (owner_id, launch_id)
);

CREATE TABLE IF NOT EXISTS leases (
    owner_id uuid NOT NULL,
    lease_id uuid NOT NULL,
    task_id uuid NOT NULL,
    attempt_id uuid NOT NULL,
    agent_id uuid NOT NULL,
    instance_id uuid NOT NULL,
    instance_generation bigint NOT NULL,
    fence bigint NOT NULL,
    credential_id uuid NOT NULL,
    grant_binding_key text NOT NULL,
    permission_ceiling jsonb NOT NULL,
    last_progress_seq bigint NOT NULL DEFAULT 0,
    liveness_at timestamptz NOT NULL DEFAULT now(),
    progress_at timestamptz,
    expires_at timestamptz NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT leases_owner_lease_unique UNIQUE (owner_id, lease_id),
    CONSTRAINT leases_owner_task_unique UNIQUE (owner_id, task_id),
    CONSTRAINT leases_owner_attempt_unique UNIQUE (owner_id, attempt_id)
);

CREATE TABLE IF NOT EXISTS checkpoints (
    owner_id uuid NOT NULL,
    task_id uuid NOT NULL,
    generation bigint NOT NULL,
    checkpoint_no bigint NOT NULL,
    input_digest text NOT NULL,
    payload jsonb NOT NULL,
    parent_checkpoint_no bigint,
    created_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT checkpoints_owner_task_generation_number_unique UNIQUE (owner_id, task_id, generation, checkpoint_no)
);

CREATE TABLE IF NOT EXISTS results (
    owner_id uuid NOT NULL,
    result_id uuid NOT NULL,
    task_id uuid NOT NULL,
    version bigint NOT NULL,
    status text NOT NULL,
    cause text NOT NULL,
    metrics jsonb NOT NULL DEFAULT '{}',
    input_digest text NOT NULL,
    payload jsonb NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT results_owner_result_unique UNIQUE (owner_id, result_id),
    CONSTRAINT results_owner_task_version_unique UNIQUE (owner_id, task_id, version)
);

CREATE TABLE IF NOT EXISTS rework_requests (
    owner_id uuid NOT NULL,
    task_id uuid NOT NULL,
    generation bigint NOT NULL,
    rejected_result_id uuid NOT NULL,
    reason text NOT NULL,
    acceptance jsonb NOT NULL,
    authorization_source text NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT rework_requests_owner_task_generation_unique UNIQUE (owner_id, task_id, generation)
);

CREATE TABLE IF NOT EXISTS artifacts (
    owner_id uuid NOT NULL,
    artifact_id uuid NOT NULL,
    kind text NOT NULL,
    object_uri text NOT NULL,
    immutable_version text NOT NULL,
    sha256 text NOT NULL,
    size_bytes bigint NOT NULL,
    status text NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT artifacts_owner_artifact_unique UNIQUE (owner_id, artifact_id)
);

CREATE TABLE IF NOT EXISTS artifact_links (
    owner_id uuid NOT NULL,
    subject_type text NOT NULL,
    subject_id uuid NOT NULL,
    artifact_id uuid NOT NULL,
    role text NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT artifact_links_owner_subject_artifact_unique UNIQUE (owner_id, subject_type, subject_id, artifact_id)
);

CREATE TABLE IF NOT EXISTS blob_uploads (
    owner_id uuid NOT NULL,
    upload_id uuid NOT NULL,
    status text NOT NULL,
    declared_sha256 text NOT NULL,
    declared_size bigint NOT NULL,
    retention_until timestamptz NOT NULL,
    expires_at timestamptz NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    completed_at timestamptz,
    CONSTRAINT blob_uploads_owner_upload_unique UNIQUE (owner_id, upload_id)
);

CREATE TABLE IF NOT EXISTS blob_upload_chunks (
    owner_id uuid NOT NULL,
    upload_id uuid NOT NULL,
    byte_offset bigint NOT NULL,
    byte_size bigint NOT NULL,
    sha256 text NOT NULL,
    object_ref text NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT blob_upload_chunks_owner_upload_offset_unique UNIQUE (owner_id, upload_id, byte_offset)
);

CREATE TABLE IF NOT EXISTS context_items (
    owner_id uuid NOT NULL,
    workflow_id uuid NOT NULL,
    item_id uuid NOT NULL,
    version bigint NOT NULL,
    item_type text NOT NULL,
    metadata jsonb NOT NULL,
    artifact_id uuid,
    result_id uuid,
    digest text NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT context_items_owner_workflow_item_version_unique UNIQUE (owner_id, workflow_id, item_id, version)
);

CREATE TABLE IF NOT EXISTS budget_ledgers (
    owner_id uuid NOT NULL,
    scope_type text NOT NULL,
    scope_id uuid NOT NULL,
    period_key text NOT NULL,
    limit_units bigint NOT NULL,
    reserved_units bigint NOT NULL DEFAULT 0,
    consumed_units bigint NOT NULL DEFAULT 0,
    updated_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT budget_ledgers_owner_scope_period_unique UNIQUE (owner_id, scope_type, scope_id, period_key)
);

CREATE TABLE IF NOT EXISTS usage_updates (
    owner_id uuid NOT NULL,
    attempt_id uuid NOT NULL,
    usage_seq bigint NOT NULL,
    provider_ref text NOT NULL,
    cumulative_usage jsonb NOT NULL,
    observed_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT usage_updates_owner_attempt_sequence_unique UNIQUE (owner_id, attempt_id, usage_seq)
);

CREATE TABLE IF NOT EXISTS physical_slots (
    owner_id uuid NOT NULL,
    resource_domain text NOT NULL,
    slot_id text NOT NULL,
    instance_id uuid,
    instance_generation bigint,
    attempt_id uuid,
    status text NOT NULL,
    stop_evidence_ref text NOT NULL DEFAULT '',
    isolation_evidence_ref text NOT NULL DEFAULT '',
    updated_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT physical_slots_owner_domain_slot_unique UNIQUE (owner_id, resource_domain, slot_id)
);

CREATE TABLE IF NOT EXISTS budget_requests (
    owner_id uuid NOT NULL,
    request_id text NOT NULL,
    attempt_id uuid NOT NULL,
    requested_units bigint NOT NULL,
    status text NOT NULL,
    source_ref text NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT budget_requests_owner_request_unique UNIQUE (owner_id, request_id)
);

CREATE TABLE IF NOT EXISTS budget_reservations (
    owner_id uuid NOT NULL,
    reservation_id uuid NOT NULL,
    attempt_id uuid NOT NULL,
    ledger_key text NOT NULL,
    reserved_units bigint NOT NULL,
    confirmed_units bigint NOT NULL DEFAULT 0,
    unknown_units bigint NOT NULL DEFAULT 0,
    status text NOT NULL,
    source_ref text NOT NULL,
    updated_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT budget_reservations_owner_reservation_unique UNIQUE (owner_id, reservation_id),
    CONSTRAINT budget_reservations_owner_attempt_ledger_unique UNIQUE (owner_id, attempt_id, ledger_key)
);

CREATE TABLE IF NOT EXISTS budget_request_reservations (
    owner_id uuid NOT NULL,
    request_id text NOT NULL,
    ledger_key text NOT NULL,
    reserved_units bigint NOT NULL,
    confirmed_units bigint NOT NULL DEFAULT 0,
    unknown_units bigint NOT NULL DEFAULT 0,
    status text NOT NULL,
    source_ref text NOT NULL,
    updated_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT budget_shares_owner_request_ledger_unique UNIQUE (owner_id, request_id, ledger_key)
);

CREATE TABLE IF NOT EXISTS effects (
    owner_id uuid NOT NULL,
    effect_id uuid NOT NULL,
    effect_type text NOT NULL,
    target_ref text NOT NULL,
    idempotency_key text NOT NULL,
    execution_generation bigint NOT NULL,
    expected_old_oid text NOT NULL,
    expected_new_oid text NOT NULL,
    observed_oid text NOT NULL DEFAULT '',
    recovery_epoch text NOT NULL,
    fence bigint NOT NULL,
    round_id uuid NOT NULL,
    manifest_digest text NOT NULL,
    status text NOT NULL,
    evidence_ref text NOT NULL DEFAULT '',
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT effects_owner_effect_unique UNIQUE (owner_id, effect_id)
);

CREATE TABLE IF NOT EXISTS command_receipts (
    owner_id uuid NOT NULL,
    credential_id uuid NOT NULL,
    grant_binding_key text NOT NULL,
    instance_binding_key text NOT NULL,
    operation text NOT NULL,
    operation_scope_key text NOT NULL,
    target_type text NOT NULL,
    target_id text NOT NULL,
    execution_generation bigint,
    attempt_id uuid,
    idempotency_key text NOT NULL,
    request_digest text NOT NULL,
    authorization_version bigint NOT NULL,
    response_payload jsonb NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT command_receipts_owner_scope_key_unique UNIQUE (owner_id, credential_id, grant_binding_key, instance_binding_key, operation, operation_scope_key, idempotency_key)
);

CREATE TABLE IF NOT EXISTS once_use_consumptions (
    owner_id uuid NOT NULL,
    permit_id uuid NOT NULL,
    semantic_scope_key text NOT NULL,
    evidence_ref text NOT NULL,
    consumed_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT once_use_consumptions_owner_permit_unique UNIQUE (owner_id, permit_id)
);

CREATE TABLE IF NOT EXISTS event_counters (
    owner_id uuid NOT NULL,
    stream_id text NOT NULL,
    recovery_epoch text NOT NULL,
    next_sequence bigint NOT NULL DEFAULT 1,
    updated_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT event_counters_owner_stream_unique UNIQUE (owner_id, stream_id)
);

CREATE TABLE IF NOT EXISTS events (
    owner_id uuid NOT NULL,
    event_id uuid NOT NULL,
    recovery_epoch text NOT NULL,
    stream_id text NOT NULL,
    sequence bigint NOT NULL,
    workflow_id uuid,
    task_id uuid,
    actor_id uuid NOT NULL,
    event_type text NOT NULL,
    schema_version bigint NOT NULL,
    object_revision bigint NOT NULL,
    payload jsonb NOT NULL,
    occurred_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT events_owner_id_unique UNIQUE (owner_id, event_id),
    CONSTRAINT events_owner_epoch_stream_sequence_unique UNIQUE (owner_id, recovery_epoch, stream_id, sequence)
);

CREATE TABLE IF NOT EXISTS wake_outbox (
    owner_id uuid NOT NULL,
    event_id uuid NOT NULL,
    destination_key text NOT NULL,
    retry_count bigint NOT NULL DEFAULT 0,
    next_attempt_at timestamptz NOT NULL DEFAULT now(),
    delivered_at timestamptz,
    delivery_metadata jsonb NOT NULL DEFAULT '{}',
    CONSTRAINT wake_outbox_owner_event_destination_unique UNIQUE (owner_id, event_id, destination_key)
);

CREATE INDEX IF NOT EXISTS assignments_task_generation_idx ON assignments (owner_id, task_id, generation);
CREATE INDEX IF NOT EXISTS subscriptions_status_expiry_idx ON subscriptions (owner_id, status, expires_at);
CREATE INDEX IF NOT EXISTS workflows_project_status_idx ON workflows (owner_id, project_id, status);
CREATE INDEX IF NOT EXISTS task_edges_workflow_revision_idx ON task_edges (owner_id, workflow_id, graph_rev);
CREATE INDEX IF NOT EXISTS tasks_workflow_status_idx ON tasks (owner_id, workflow_id, status);
CREATE INDEX IF NOT EXISTS parent_yields_parent_status_idx ON parent_yields (owner_id, parent_task_id, status);
CREATE INDEX IF NOT EXISTS attempts_task_generation_idx ON attempts (owner_id, task_id, generation);
CREATE INDEX IF NOT EXISTS results_task_created_idx ON results (owner_id, task_id, created_at);
CREATE INDEX IF NOT EXISTS context_items_workflow_type_idx ON context_items (owner_id, workflow_id, item_type);
CREATE INDEX IF NOT EXISTS budget_reservations_status_idx ON budget_reservations (owner_id, status);
CREATE INDEX IF NOT EXISTS effects_status_idx ON effects (owner_id, status);
CREATE INDEX IF NOT EXISTS events_workflow_sequence_idx ON events (owner_id, workflow_id, sequence);
CREATE INDEX IF NOT EXISTS events_task_sequence_idx ON events (owner_id, task_id, sequence);
CREATE INDEX IF NOT EXISTS wake_outbox_pending_idx ON wake_outbox (owner_id, next_attempt_at);
