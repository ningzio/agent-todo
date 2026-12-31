package postgres

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"time"

	"github.com/ningzio/agent-todo/loom/model"
)

type receiptEnvelope struct {
	Authorization authSnapshot    `json:"authorization"`
	Response      json.RawMessage `json:"response"`
}

func sameAuthSnapshot(left, right authSnapshot) bool {
	return reflect.DeepEqual(left, right)
}

func readCommandReceipt(ctx context.Context, tx *sql.Tx, actor A3A4Actor, snapshot authSnapshot, operation, scope, key, digest string, checkLease bool) (json.RawMessage, bool, error) {
	if key == "" || strings.TrimSpace(key) != key {
		return nil, false, operationError(model.ErrorInvalidArgument, nil)
	}
	var previousDigest string
	var authorizationVersion int64
	var raw []byte
	err := tx.QueryRowContext(ctx, `SELECT request_digest, authorization_version, response_payload
FROM command_receipts WHERE owner_id = $1 AND credential_id = $2 AND grant_binding_key = $3
AND instance_binding_key = $4 AND operation = $5 AND operation_scope_key = $6 AND idempotency_key = $7`,
		actor.OwnerID, actor.CredentialID, snapshot.GrantBindingKey, snapshot.InstanceBindingKey, operation, scope, key).
		Scan(&previousDigest, &authorizationVersion, &raw)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, fmt.Errorf("read command receipt: %w", err)
	}

	var envelope receiptEnvelope
	if err := json.Unmarshal(raw, &envelope); err != nil {
		return nil, true, fmt.Errorf("decode command receipt envelope: %w", err)
	}
	if authorizationVersion != envelope.Authorization.GrantVersion || !sameAuthSnapshot(envelope.Authorization, snapshot) {
		return nil, true, operationError(model.ErrorAuthorizationChanged, nil)
	}
	if digest != "" && previousDigest != digest {
		return nil, true, operationError(model.ErrorIdempotencyConflict, nil)
	}
	if checkLease {
		var response struct {
			LeaseID model.ID `json:"lease_id"`
		}
		if err := json.Unmarshal(envelope.Response, &response); err != nil {
			return nil, true, fmt.Errorf("decode lease ID from receipt: %w", err)
		}
		var active bool
		err := tx.QueryRowContext(ctx, `SELECT leases.expires_at > clock_timestamp() AND tasks.active_lease_id IS NOT DISTINCT FROM leases.lease_id
AND tasks.fence=leases.fence AND tasks.status IN ('ready','running') AND leases.credential_id=$3
AND leases.instance_id=$4 AND leases.instance_generation=$5 AND leases.task_id=$6 AND leases.grant_binding_key=$7
FROM leases JOIN tasks ON tasks.owner_id = leases.owner_id AND tasks.task_id = leases.task_id
JOIN attempts a ON a.owner_id=leases.owner_id AND a.attempt_id=leases.attempt_id AND a.generation=tasks.generation
 AND a.fence=leases.fence AND a.status IN ('leased','running')
JOIN assignments d ON d.owner_id=leases.owner_id AND d.dispatch_id=tasks.current_dispatch_id
 AND d.claim_lease_id=leases.lease_id AND d.status='claimed' AND d.generation=tasks.generation
WHERE leases.owner_id = $1 AND leases.lease_id = $2`, actor.OwnerID, response.LeaseID, actor.CredentialID, actor.InstanceID, actor.InstanceGeneration, actor.TaskID, snapshot.GrantBindingKey).Scan(&active)
		if errors.Is(err, sql.ErrNoRows) || err == nil && !active {
			return nil, true, operationError(model.ErrorStaleLease, nil)
		}
		if err != nil {
			return nil, true, fmt.Errorf("revalidate claim receipt lease: %w", err)
		}
	}
	if operation == "submit" {
		var response struct {
			ResultID model.ID `json:"result_id"`
		}
		if err := json.Unmarshal(envelope.Response, &response); err != nil {
			return nil, true, err
		}
		var current bool
		err := tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM tasks t JOIN results r
          ON r.owner_id=t.owner_id AND r.task_id=t.task_id AND r.result_id=t.current_result_id
          WHERE t.owner_id=$1 AND t.task_id=$2 AND t.status='succeeded' AND r.result_id=$3)`, actor.OwnerID, actor.TaskID, response.ResultID).Scan(&current)
		if err != nil {
			return nil, true, err
		}
		if !current {
			return nil, true, operationError(model.ErrorStaleLease, nil)
		}
	}
	return envelope.Response, true, nil
}

func writeCommandReceipt(ctx context.Context, tx *sql.Tx, actor A3A4Actor, snapshot authSnapshot, operation, scope, key, digest, targetType string, targetID model.ID, generation int64, attemptID model.ID, response any) error {
	encodedResponse, err := json.Marshal(response)
	if err != nil {
		return fmt.Errorf("encode command response: %w", err)
	}
	encodedEnvelope, err := json.Marshal(receiptEnvelope{Authorization: snapshot, Response: encodedResponse})
	if err != nil {
		return fmt.Errorf("encode command receipt envelope: %w", err)
	}
	var executionGeneration any
	var storedAttempt any
	if generation > 0 {
		executionGeneration = generation
	}
	if attemptID != "" {
		storedAttempt = attemptID
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO command_receipts
(owner_id, credential_id, grant_binding_key, instance_binding_key, operation, operation_scope_key,
target_type, target_id, execution_generation, attempt_id, idempotency_key, request_digest,
authorization_version, response_payload)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14)`, actor.OwnerID,
		actor.CredentialID, snapshot.GrantBindingKey, snapshot.InstanceBindingKey, operation, scope,
		targetType, targetID, executionGeneration, storedAttempt, key, digest, snapshot.GrantVersion, encodedEnvelope); err != nil {
		return fmt.Errorf("save command receipt: %w", err)
	}
	return nil
}

// ReadReceipt returns a response only after the current credential, grant and
// task/session intersection matches the exact snapshot that produced it.
func (store *A3A4Store) ReadReceipt(ctx context.Context, actor A3A4Actor, operation, scope, key string) (json.RawMessage, error) {
	var action string
	checkLease := operation != "submit"
	switch operation {
	case "claim":
		action = permissionTaskClaim
	case "submit":
		action = permissionTaskSubmit
	case "start":
		action = permissionTaskStart
	case "progress":
		action = permissionTaskProgress
	case "renew":
		action = permissionTaskRenew
	default:
		return nil, operationError(model.ErrorInvalidArgument, nil)
	}
	if err := store.preflight(actor, action); err != nil {
		return nil, err
	}
	trace := make([]string, 0, 3)
	tx, err := beginA3A4(ctx, store.db)
	if err != nil {
		return nil, err
	}
	defer rollbackA3A4(tx)
	if err := lockActor(ctx, tx, actor, &trace); err != nil {
		return nil, err
	}
	snapshot, err := store.authorize(ctx, tx, actor, action)
	if err != nil {
		return nil, withLockTrace(err, trace)
	}
	if _, err := lockExecutionIdentity(ctx, tx, actor, &trace); err != nil {
		return nil, err
	}
	response, found, err := readCommandReceipt(ctx, tx, actor, snapshot, operation, scope, key, "", checkLease)
	if err != nil {
		return nil, withLockTrace(err, trace)
	}
	if !found {
		return nil, operationError(model.ErrorNotFound, trace)
	}
	if err := commitAuthorized(ctx, tx, actor, time.Time{}, "", trace); err != nil {
		return nil, fmt.Errorf("commit receipt read: %w", err)
	}
	return response, nil
}

type leaseHint struct {
	taskID             model.ID
	attemptID          model.ID
	agentID            model.ID
	instanceID         model.ID
	instanceGeneration int64
	fence              int64
	credentialID       model.ID
	grantBindingKey    string
	permissionRaw      []byte
	expiresAt          time.Time
}

type leaseContext struct {
	hint           leaseHint
	workflowID     model.ID
	projectID      model.ID
	definitionRev  int64
	taskGeneration int64
	dispatchID     sql.NullString
	resourceDomain string
	slotID         string
	taskStatus     string
	attemptStatus  string
	leaseExpiresAt time.Time
	lastProgress   int64
	activeLeaseID  sql.NullString
}

func loadLeaseHint(ctx context.Context, tx *sql.Tx, ownerID, leaseID model.ID) (leaseHint, error) {
	var hint leaseHint
	err := tx.QueryRowContext(ctx, `SELECT task_id, attempt_id, agent_id, instance_id, instance_generation,
fence, credential_id, grant_binding_key, permission_ceiling, expires_at FROM leases
WHERE owner_id = $1 AND lease_id = $2`, ownerID, leaseID).
		Scan(&hint.taskID, &hint.attemptID, &hint.agentID, &hint.instanceID, &hint.instanceGeneration,
			&hint.fence, &hint.credentialID, &hint.grantBindingKey, &hint.permissionRaw, &hint.expiresAt)
	return hint, err
}

// All receipt reads take the same live Workflow and instance locks as writes.
func lockExecutionIdentity(ctx context.Context, tx *sql.Tx, actor A3A4Actor, trace *[]string) (string, error) {
	project, status, _, err := lockWorkflow(ctx, tx, actor.OwnerID, actor.WorkflowID, trace)
	if errors.Is(err, sql.ErrNoRows) || err == nil && (project != actor.ProjectID || status == "cancelled" || status == "failed") {
		return "", operationError(model.ErrorAuthorizationChanged, *trace)
	}
	if err != nil {
		return "", err
	}
	domain, _, err := lockAgentAndInstance(ctx, tx, actor, trace)
	if errors.Is(err, sql.ErrNoRows) {
		return "", operationError(model.ErrorAuthorizationChanged, *trace)
	}
	if err != nil {
		return "", err
	}
	var current bool
	err = tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM tasks t JOIN event_counters e ON e.owner_id=t.owner_id
        WHERE t.owner_id=$1 AND t.task_id=$2 AND t.workflow_id=$3 AND e.stream_id=$4 AND e.recovery_epoch=$5)`, actor.OwnerID, actor.TaskID, actor.WorkflowID, rootStreamID, actor.RecoveryEpoch).Scan(&current)
	if err != nil {
		return "", err
	}
	if !current {
		return "", operationError(model.ErrorAuthorizationChanged, *trace)
	}
	return domain, nil
}

func (store *A3A4Store) lockLeaseContext(ctx context.Context, tx *sql.Tx, actor A3A4Actor, leaseID model.ID, snapshot authSnapshot, action, domain string, trace *[]string) (leaseContext, error) {
	var state leaseContext
	hint, err := loadLeaseHint(ctx, tx, actor.OwnerID, leaseID)
	if errors.Is(err, sql.ErrNoRows) {
		return state, operationError(model.ErrorStaleLease, *trace)
	}
	if err != nil {
		return state, fmt.Errorf("read lease binding hint: %w", err)
	}
	state.hint = hint
	if hint.taskID != actor.TaskID || hint.agentID != actor.AgentID || hint.instanceID != actor.InstanceID || hint.instanceGeneration != actor.InstanceGeneration || hint.credentialID != actor.CredentialID {
		return state, operationError(model.ErrorStaleLease, *trace)
	}
	var leaseSnapshot authSnapshot
	if err := json.Unmarshal(hint.permissionRaw, &leaseSnapshot); err != nil {
		return state, operationError(model.ErrorStaleLease, *trace)
	}
	if hint.grantBindingKey != snapshot.GrantBindingKey || !scopeContains(leaseSnapshot.Scopes, action) {
		return state, operationError(model.ErrorAuthorizationChanged, *trace)
	}
	// A wider host ceiling can never expand the permissions sealed at claim.
	snapshot.Scopes = leaseSnapshot.Scopes
	if !sameAuthSnapshot(leaseSnapshot, snapshot) {
		return state, operationError(model.ErrorAuthorizationChanged, *trace)
	}
	err = tx.QueryRowContext(ctx, `SELECT tasks.workflow_id, workflows.project_id, tasks.definition_rev,
tasks.generation, tasks.current_dispatch_id, tasks.status, tasks.active_lease_id
FROM tasks JOIN workflows ON workflows.owner_id = tasks.owner_id AND workflows.workflow_id = tasks.workflow_id
WHERE tasks.owner_id = $1 AND tasks.task_id = $2`, actor.OwnerID, hint.taskID).
		Scan(&state.workflowID, &state.projectID, &state.definitionRev, &state.taskGeneration,
			&state.dispatchID, &state.taskStatus, &state.activeLeaseID)
	if errors.Is(err, sql.ErrNoRows) {
		return state, operationError(model.ErrorStaleLease, *trace)
	}
	if err != nil {
		return state, fmt.Errorf("read Task lock hints: %w", err)
	}
	if state.workflowID != actor.WorkflowID || state.projectID != actor.ProjectID {
		return state, operationError(model.ErrorAuthorizationChanged, *trace)
	}
	err = tx.QueryRowContext(ctx, `SELECT resource_domain, slot_id FROM physical_slots
WHERE owner_id = $1 AND attempt_id = $2`, actor.OwnerID, hint.attemptID).Scan(&state.resourceDomain, &state.slotID)
	if errors.Is(err, sql.ErrNoRows) {
		return state, operationError(model.ErrorStaleLease, *trace)
	}
	if err != nil {
		return state, fmt.Errorf("read physical slot hint: %w", err)
	}
	if domain != state.resourceDomain {
		return state, operationError(model.ErrorStaleLease, *trace)
	}
	var slotStatus string
	var slotAttempt sql.NullString
	err = tx.QueryRowContext(ctx, `SELECT status, attempt_id FROM physical_slots
WHERE owner_id = $1 AND resource_domain = $2 AND slot_id = $3 AND instance_id=$4 AND instance_generation=$5 FOR UPDATE`, actor.OwnerID, state.resourceDomain, state.slotID, actor.InstanceID, actor.InstanceGeneration).
		Scan(&slotStatus, &slotAttempt)
	if errors.Is(err, sql.ErrNoRows) {
		return state, operationError(model.ErrorStaleLease, *trace)
	}
	if err != nil {
		return state, fmt.Errorf("lock physical slot for lease operation: %w", err)
	}
	*trace = append(*trace, "physical_slot/"+state.resourceDomain+"/"+state.slotID)
	if slotStatus != "occupied" || !slotAttempt.Valid || slotAttempt.String != string(hint.attemptID) {
		return state, operationError(model.ErrorStaleLease, *trace)
	}
	if !state.dispatchID.Valid {
		return state, operationError(model.ErrorStaleLease, *trace)
	}
	var binding []byte
	err = tx.QueryRowContext(ctx, `SELECT authorization_binding FROM assignments
        WHERE owner_id=$1 AND dispatch_id=$2 AND claim_lease_id=$3 AND task_id=$4 AND recovery_epoch=$5
        AND generation=$6 AND status='claimed' AND workflow_id=$7 AND project_id=$8 AND agent_id=$9
        AND instance_binding_key IN ('unbound',$10) FOR SHARE`, actor.OwnerID, state.dispatchID.String, leaseID, actor.TaskID,
		actor.RecoveryEpoch, state.taskGeneration, actor.WorkflowID, actor.ProjectID, actor.AgentID, snapshot.InstanceBindingKey).Scan(&binding)
	if errors.Is(err, sql.ErrNoRows) {
		return state, operationError(model.ErrorStaleLease, *trace)
	}
	if err != nil {
		return state, fmt.Errorf("lock dispatch binding: %w", err)
	}
	*trace = append(*trace, "dispatch/"+state.dispatchID.String)
	if err := validateDispatchAuthorization(binding, snapshot); err != nil {
		return state, withLockTrace(err, *trace)
	}
	var attemptFence int64
	err = tx.QueryRowContext(ctx, `SELECT status, fence FROM attempts WHERE owner_id = $1 AND attempt_id = $2 AND task_id=$3 AND generation=$4 AND instance_id=$5 AND instance_generation=$6 FOR UPDATE`, actor.OwnerID, hint.attemptID, actor.TaskID, state.taskGeneration, actor.InstanceID, actor.InstanceGeneration).Scan(&state.attemptStatus, &attemptFence)
	if errors.Is(err, sql.ErrNoRows) {
		return state, operationError(model.ErrorStaleLease, *trace)
	}
	if err != nil {
		return state, fmt.Errorf("lock Attempt row: %w", err)
	}
	if attemptFence != hint.fence {
		return state, operationError(model.ErrorStaleLease, *trace)
	}
	*trace = append(*trace, "attempt/"+string(hint.attemptID))

	err = tx.QueryRowContext(ctx, `SELECT expires_at, last_progress_seq FROM leases
WHERE owner_id = $1 AND lease_id = $2 AND task_id=$3 AND attempt_id=$4 AND agent_id=$5
    AND instance_id=$6 AND instance_generation=$7 AND fence=$8 AND credential_id=$9
    AND grant_binding_key=$10 AND permission_ceiling=$11::jsonb FOR UPDATE`, actor.OwnerID, leaseID,
		actor.TaskID, hint.attemptID, actor.AgentID, actor.InstanceID, actor.InstanceGeneration, hint.fence, actor.CredentialID,
		snapshot.GrantBindingKey, hint.permissionRaw).Scan(&state.leaseExpiresAt, &state.lastProgress)
	if errors.Is(err, sql.ErrNoRows) {
		return state, operationError(model.ErrorStaleLease, *trace)
	}
	if err != nil {
		return state, fmt.Errorf("lock Lease row: %w", err)
	}
	*trace = append(*trace, "lease/"+string(leaseID))
	var lockedTaskStatus string
	var lockedGeneration, lockedDefinitionRevision int64
	var lockedDispatch, lockedActiveLease sql.NullString
	err = tx.QueryRowContext(ctx, `SELECT status, generation, definition_rev, current_dispatch_id, active_lease_id
FROM tasks WHERE owner_id = $1 AND task_id = $2 AND fence=$3 AND workflow_id=$4 FOR UPDATE`, actor.OwnerID, hint.taskID, hint.fence, actor.WorkflowID).
		Scan(&lockedTaskStatus, &lockedGeneration, &lockedDefinitionRevision, &lockedDispatch, &lockedActiveLease)
	if errors.Is(err, sql.ErrNoRows) {
		return state, operationError(model.ErrorStaleLease, *trace)
	}
	if err != nil {
		return state, fmt.Errorf("lock Task for lease operation: %w", err)
	}
	*trace = append(*trace, "task/"+string(hint.taskID))
	if state.dispatchID.Valid != lockedDispatch.Valid || state.dispatchID.Valid && state.dispatchID.String != lockedDispatch.String || state.taskGeneration != lockedGeneration || state.definitionRev != lockedDefinitionRevision {
		return state, operationError(model.ErrorStaleLease, *trace)
	}
	state.taskStatus = lockedTaskStatus
	state.activeLeaseID = lockedActiveLease
	var leaseLive bool
	if err := tx.QueryRowContext(ctx, "SELECT clock_timestamp() < $1", state.leaseExpiresAt).Scan(&leaseLive); err != nil {
		return state, err
	}
	if !state.activeLeaseID.Valid || state.activeLeaseID.String != string(leaseID) || !leaseLive || state.attemptStatus != "leased" && state.attemptStatus != "running" || state.taskStatus != "ready" && state.taskStatus != "running" {
		return state, operationError(model.ErrorStaleLease, *trace)
	}
	return state, nil
}

// LeaseCommandResult is the durable response for Start, Progress and Renew.
type LeaseCommandResult struct {
	TaskID    model.ID  `json:"task_id"`
	LeaseID   model.ID  `json:"lease_id"`
	Fence     int64     `json:"fence"`
	State     string    `json:"state"`
	Sequence  int64     `json:"sequence,omitempty"`
	ExpiresAt time.Time `json:"expires_at,omitempty"`
	Replayed  bool      `json:"replayed"`
	LockTrace []string  `json:"-"`
}

type leaseCommandKind string

const (
	leaseCommandStart    leaseCommandKind = "start"
	leaseCommandProgress leaseCommandKind = "progress"
	leaseCommandRenew    leaseCommandKind = "renew"
)

// StartAttempt records the first process start under the current lease.
func (store *A3A4Store) StartAttempt(ctx context.Context, actor A3A4Actor, leaseID model.ID, idempotencyKey string) (LeaseCommandResult, error) {
	return store.leaseCommand(ctx, actor, leaseID, idempotencyKey, leaseCommandStart, 0, 0)
}

// ReportProgress records a strictly increasing progress sequence.
func (store *A3A4Store) ReportProgress(ctx context.Context, actor A3A4Actor, leaseID model.ID, idempotencyKey string, sequence int64) (LeaseCommandResult, error) {
	return store.leaseCommand(ctx, actor, leaseID, idempotencyKey, leaseCommandProgress, sequence, 0)
}

// RenewLease extends a still-live lease. An expired lease always returns stale_lease.
func (store *A3A4Store) RenewLease(ctx context.Context, actor A3A4Actor, leaseID model.ID, idempotencyKey string, ttl time.Duration) (LeaseCommandResult, error) {
	return store.leaseCommand(ctx, actor, leaseID, idempotencyKey, leaseCommandRenew, 0, ttl)
}

func (store *A3A4Store) leaseCommand(ctx context.Context, actor A3A4Actor, leaseID model.ID, key string, kind leaseCommandKind, sequence int64, ttl time.Duration) (LeaseCommandResult, error) {
	var action string
	switch kind {
	case leaseCommandStart:
		action = permissionTaskStart
	case leaseCommandProgress:
		action = permissionTaskProgress
	case leaseCommandRenew:
		action = permissionTaskRenew
		if ttl.Microseconds() <= 0 {
			return LeaseCommandResult{}, operationError(model.ErrorInvalidArgument, nil)
		}
	default:
		return LeaseCommandResult{}, operationError(model.ErrorInvalidArgument, nil)
	}
	if err := store.preflight(actor, action); err != nil {
		return LeaseCommandResult{}, err
	}
	if key == "" || len(key) > 256 || strings.TrimSpace(key) != key || kind == leaseCommandProgress && sequence <= 0 {
		return LeaseCommandResult{}, operationError(model.ErrorInvalidArgument, nil)
	}
	trace := make([]string, 0, 12)
	tx, err := beginA3A4(ctx, store.db)
	if err != nil {
		return LeaseCommandResult{}, err
	}
	defer rollbackA3A4(tx)
	if err := lockActor(ctx, tx, actor, &trace); err != nil {
		return LeaseCommandResult{}, err
	}
	snapshot, err := store.authorize(ctx, tx, actor, action)
	if err != nil {
		return LeaseCommandResult{}, withLockTrace(err, trace)
	}
	domain, err := lockExecutionIdentity(ctx, tx, actor, &trace)
	if err != nil {
		return LeaseCommandResult{}, err
	}
	requestDigest, _, err := digestJSON(struct {
		LeaseID  model.ID
		Kind     leaseCommandKind
		Sequence int64
		TTL      int64
	}{leaseID, kind, sequence, int64(ttl)})
	if err != nil {
		return LeaseCommandResult{}, err
	}
	scope := "lease/" + string(leaseID)
	if replay, found, err := readCommandReceipt(ctx, tx, actor, snapshot, string(kind), scope, key, requestDigest, true); err != nil {
		return LeaseCommandResult{}, withLockTrace(err, trace)
	} else if found {
		var response LeaseCommandResult
		if err := json.Unmarshal(replay, &response); err != nil {
			return LeaseCommandResult{}, fmt.Errorf("decode lease command receipt: %w", err)
		}
		response.Replayed = true
		response.LockTrace = append([]string(nil), trace...)
		if err := commitAuthorized(ctx, tx, actor, time.Time{}, "", trace); err != nil {
			return LeaseCommandResult{}, fmt.Errorf("commit lease receipt read: %w", err)
		}
		return response, nil
	}
	state, err := store.lockLeaseContext(ctx, tx, actor, leaseID, snapshot, action, domain, &trace)
	if err != nil {
		return LeaseCommandResult{}, withLockTrace(err, trace)
	}
	result := LeaseCommandResult{TaskID: state.hint.taskID, LeaseID: leaseID, Fence: state.hint.fence}
	switch kind {
	case leaseCommandStart:
		if state.attemptStatus != "leased" || state.taskStatus != "ready" {
			return LeaseCommandResult{}, operationError(model.ErrorConflict, trace)
		}
		if _, err := tx.ExecContext(ctx, `UPDATE attempts SET status = 'running', started_at = now()
WHERE owner_id = $1 AND attempt_id = $2 AND status = 'leased'`, actor.OwnerID, state.hint.attemptID); err != nil {
			return LeaseCommandResult{}, fmt.Errorf("mark Attempt started: %w", err)
		}
		if _, err := tx.ExecContext(ctx, `UPDATE tasks SET status = 'running', updated_at = now()
WHERE owner_id = $1 AND task_id = $2 AND active_lease_id = $3`, actor.OwnerID, state.hint.taskID, leaseID); err != nil {
			return LeaseCommandResult{}, fmt.Errorf("mark Task running: %w", err)
		}
		result.State = "running"
	case leaseCommandProgress:
		if state.attemptStatus != "running" || state.taskStatus != "running" || sequence != state.lastProgress+1 {
			return LeaseCommandResult{}, operationError(model.ErrorConflict, trace)
		}
		if _, err := tx.ExecContext(ctx, `UPDATE leases SET last_progress_seq = $1, progress_at = now(), liveness_at = now()
WHERE owner_id = $2 AND lease_id = $3`, sequence, actor.OwnerID, leaseID); err != nil {
			return LeaseCommandResult{}, fmt.Errorf("record Task progress: %w", err)
		}
		result.State = "running"
		result.Sequence = sequence
	case leaseCommandRenew:
		if state.attemptStatus != "leased" && state.attemptStatus != "running" {
			return LeaseCommandResult{}, operationError(model.ErrorStaleLease, trace)
		}
		if err := tx.QueryRowContext(ctx, `UPDATE leases SET expires_at = clock_timestamp()+$1*interval '1 microsecond' WHERE owner_id = $2 AND lease_id = $3 RETURNING expires_at`, ttl.Microseconds(), actor.OwnerID, leaseID).Scan(&result.ExpiresAt); err != nil {
			return LeaseCommandResult{}, fmt.Errorf("renew logical lease: %w", err)
		}
		result.State = state.attemptStatus
	}
	if err := writeCommandReceipt(ctx, tx, actor, snapshot, string(kind), scope, key, requestDigest, "lease", leaseID, state.taskGeneration, state.hint.attemptID, result); err != nil {
		return LeaseCommandResult{}, err
	}
	if err := appendA3A4Event(ctx, tx, actor.OwnerID, actor.WorkflowID, actor.AgentID, actor.RecoveryEpoch, "lease."+string(kind), state.hint.fence, map[string]any{"lease_id": leaseID, "task_id": state.hint.taskID, "sequence": sequence}, &trace); err != nil {
		return LeaseCommandResult{}, err
	}
	result.LockTrace = append([]string(nil), trace...)
	if err := commitAuthorized(ctx, tx, actor, state.leaseExpiresAt, model.ErrorStaleLease, trace); err != nil {
		return LeaseCommandResult{}, fmt.Errorf("commit lease command: %w", err)
	}
	return result, nil
}

// SubmitResult stores one immutable Result and its scoped idempotency receipt.
func (store *A3A4Store) SubmitResult(ctx context.Context, actor A3A4Actor, leaseID, resultID model.ID, idempotencyKey string, payload json.RawMessage) (model.ID, error) {
	if err := store.preflight(actor, permissionTaskSubmit); err != nil {
		return "", err
	}
	if _, err := model.ParseID(string(leaseID)); err != nil {
		return "", operationError(model.ErrorInvalidArgument, nil)
	}
	if _, err := model.ParseID(string(resultID)); err != nil {
		return "", operationError(model.ErrorInvalidArgument, nil)
	}
	if idempotencyKey == "" || len(idempotencyKey) > 256 || strings.TrimSpace(idempotencyKey) != idempotencyKey {
		return "", operationError(model.ErrorInvalidArgument, nil)
	}
	store.checkpoint("preflight", nil)
	resultPayload, payloadDigest, err := validResultPayload(payload)
	if err != nil {
		return "", operationError(model.ErrorInvalidArgument, nil)
	}
	trace := make([]string, 0, 12)
	tx, err := beginA3A4(ctx, store.db)
	if err != nil {
		return "", err
	}
	defer rollbackA3A4(tx)
	if err := lockActor(ctx, tx, actor, &trace); err != nil {
		return "", err
	}
	snapshot, err := store.authorize(ctx, tx, actor, permissionTaskSubmit)
	if err != nil {
		return "", withLockTrace(err, trace)
	}
	domain, err := lockExecutionIdentity(ctx, tx, actor, &trace)
	if err != nil {
		return "", err
	}

	requestDigest, _, err := digestJSON(struct {
		LeaseID  model.ID
		ResultID model.ID
		Payload  string
	}{leaseID, resultID, payloadDigest})
	if err != nil {
		return "", err
	}
	scope := "task/" + string(actor.TaskID)
	if replay, found, err := readCommandReceipt(ctx, tx, actor, snapshot, "submit", scope, idempotencyKey, requestDigest, false); err != nil {
		return "", withLockTrace(err, trace)
	} else if found {
		var response struct {
			ResultID model.ID `json:"result_id"`
		}
		if err := json.Unmarshal(replay, &response); err != nil {
			return "", fmt.Errorf("decode Result receipt: %w", err)
		}
		if err := commitAuthorized(ctx, tx, actor, time.Time{}, "", trace); err != nil {
			return "", fmt.Errorf("commit Result receipt read: %w", err)
		}
		return response.ResultID, nil
	}
	state, err := store.lockLeaseContext(ctx, tx, actor, leaseID, snapshot, permissionTaskSubmit, domain, &trace)
	if err != nil {
		return "", withLockTrace(err, trace)
	}
	if state.attemptStatus != "running" || state.taskStatus != "running" {
		return "", operationError(model.ErrorStaleLease, trace)
	}
	var nextVersion int64
	if err := tx.QueryRowContext(ctx, `SELECT COALESCE(max(version), 0) + 1 FROM results
WHERE owner_id = $1 AND task_id = $2`, actor.OwnerID, actor.TaskID).Scan(&nextVersion); err != nil {
		return "", fmt.Errorf("allocate Result version: %w", err)
	}
	inserted, err := tx.ExecContext(ctx, `INSERT INTO results
(owner_id, result_id, task_id, version, status, cause, metrics, input_digest, payload)
SELECT $1, $2, $3, $4, 'succeeded', 'agent', '{}', inputs.digest, $5
FROM attempts JOIN inputs ON inputs.owner_id = attempts.owner_id AND inputs.input_id = attempts.input_id
WHERE attempts.owner_id = $1 AND attempts.attempt_id = $6`, actor.OwnerID, resultID, actor.TaskID, nextVersion, resultPayload, state.hint.attemptID)
	if err != nil {
		return "", fmt.Errorf("insert immutable Result: %w", err)
	}
	if err := requireOneRow(inserted, "insert immutable Result"); err != nil {
		return "", err
	}
	if _, err := tx.ExecContext(ctx, `UPDATE attempts SET status = 'completed'
WHERE owner_id = $1 AND attempt_id = $2 AND status = 'running'`, actor.OwnerID, state.hint.attemptID); err != nil {
		return "", fmt.Errorf("complete Attempt: %w", err)
	}
	if _, err := tx.ExecContext(ctx, `UPDATE tasks SET status = 'succeeded', current_result_id = $1,
active_lease_id = NULL, updated_at = now() WHERE owner_id = $2 AND task_id = $3 AND active_lease_id = $4`, resultID, actor.OwnerID, actor.TaskID, leaseID); err != nil {
		return "", fmt.Errorf("publish Task Result pointer: %w", err)
	}
	if _, err := tx.ExecContext(ctx, `UPDATE leases SET expires_at = now() WHERE owner_id = $1 AND lease_id = $2`, actor.OwnerID, leaseID); err != nil {
		return "", fmt.Errorf("close completed logical lease: %w", err)
	}
	response := struct {
		ResultID model.ID `json:"result_id"`
		Version  int64    `json:"version"`
	}{resultID, nextVersion}
	if err := writeCommandReceipt(ctx, tx, actor, snapshot, "submit", scope, idempotencyKey, requestDigest, "task", actor.TaskID, state.taskGeneration, state.hint.attemptID, response); err != nil {
		return "", err
	}
	if err := appendA3A4Event(ctx, tx, actor.OwnerID, actor.WorkflowID, actor.AgentID, actor.RecoveryEpoch, "result.submitted", nextVersion, map[string]any{"task_id": actor.TaskID, "result_id": resultID, "version": nextVersion}, &trace); err != nil {
		return "", err
	}
	store.checkpoint("submit", trace)
	if err := commitAuthorized(ctx, tx, actor, state.leaseExpiresAt, model.ErrorStaleLease, trace); err != nil {
		return "", fmt.Errorf("commit Result submission: %w", err)
	}
	return resultID, nil
}

// RevalidateEffect checks the same current authorization and logical lease gate
// that external effects must use immediately before their boundary call.
func (store *A3A4Store) RevalidateEffect(ctx context.Context, actor A3A4Actor, leaseID model.ID) error {
	if err := store.preflight(actor, permissionTaskEffect); err != nil {
		return err
	}
	trace := make([]string, 0, 12)
	tx, err := beginA3A4(ctx, store.db)
	if err != nil {
		return err
	}
	defer rollbackA3A4(tx)
	if err := lockActor(ctx, tx, actor, &trace); err != nil {
		return err
	}
	snapshot, err := store.authorize(ctx, tx, actor, permissionTaskEffect)
	if err != nil {
		return withLockTrace(err, trace)
	}
	domain, err := lockExecutionIdentity(ctx, tx, actor, &trace)
	if err != nil {
		return err
	}
	state, err := store.lockLeaseContext(ctx, tx, actor, leaseID, snapshot, permissionTaskEffect, domain, &trace)
	if err != nil {
		return withLockTrace(err, trace)
	}
	if state.attemptStatus != "running" || state.taskStatus != "running" {
		return operationError(model.ErrorStaleLease, trace)
	}
	if err := commitAuthorized(ctx, tx, actor, state.leaseExpiresAt, model.ErrorStaleLease, trace); err != nil {
		return fmt.Errorf("commit effect revalidation: %w", err)
	}
	return nil
}
