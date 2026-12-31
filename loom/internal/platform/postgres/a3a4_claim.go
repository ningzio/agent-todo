package postgres

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/ningzio/agent-todo/loom/internal/sched"
	"github.com/ningzio/agent-todo/loom/model"
)

// BudgetNeed is one trusted task-definition budget ledger allocation.
type BudgetNeed struct {
	ScopeType string   `json:"scope_type"`
	ScopeID   model.ID `json:"scope_id"`
	PeriodKey string   `json:"period_key"`
	Units     int64    `json:"units"`
}

// ClaimRequest identifies one exact dispatch and one host-allocated lease attempt.
type ClaimRequest struct {
	ProviderRequests []ProviderRequest
	Actor            A3A4Actor
	DispatchID       model.ID
	LeaseID          model.ID
	AttemptID        model.ID
	LaunchID         model.ID
	SlotID           string
	IdempotencyKey   string
	LeaseTTL         time.Duration
}

// ClaimResult is the only success envelope returned by Claim.
type ClaimResult struct {
	Children   *ChildList `json:"children,omitempty"`
	TaskID     model.ID   `json:"task_id"`
	DispatchID model.ID   `json:"dispatch_id"`
	LeaseID    model.ID   `json:"lease_id"`
	AttemptID  model.ID   `json:"attempt_id"`
	Fence      int64      `json:"fence"`
	Replayed   bool       `json:"replayed"`
	LockTrace  []string   `json:"-"`
}

type assignmentHint struct {
	projectID          model.ID
	workflowID         model.ID
	taskID             model.ID
	agentID            model.ID
	generation         int64
	graphRevision      int64
	instanceBindingKey string
	recoveryEpoch      string
	expiresAt          time.Time
	status             string
	authorizationRaw   []byte
}

type budgetLedgerState struct {
	need          BudgetNeed
	limitUnits    int64
	reservedUnits int64
	consumedUnits int64
}

func (request ClaimRequest) validate() error {
	for _, id := range []model.ID{request.DispatchID, request.LeaseID, request.AttemptID, request.LaunchID} {
		if _, err := model.ParseID(string(id)); err != nil {
			return err
		}
	}
	if request.SlotID == "" || len(request.SlotID) > 200 || strings.TrimSpace(request.SlotID) != request.SlotID || request.IdempotencyKey == "" || len(request.IdempotencyKey) > 256 || request.LeaseTTL.Microseconds() <= 0 {
		return errors.New("claim slot, idempotency key and positive lease TTL are required")
	}
	return nil
}

func (store *A3A4Store) Claim(ctx context.Context, request ClaimRequest) (ClaimResult, error) {
	return store.claim(ctx, request, false)
}

// ClaimNext receives a host-selected candidate. A push assignment, including
// one installed between selection and the task lock, always wins over pull.
func (store *A3A4Store) ClaimNext(ctx context.Context, request ClaimRequest) (ClaimResult, error) {
	return store.claim(ctx, request, true)
}

func (store *A3A4Store) claim(ctx context.Context, request ClaimRequest, pull bool) (ClaimResult, error) {
	if err := request.validate(); err != nil {
		return ClaimResult{}, operationError(model.ErrorInvalidArgument, nil)
	}
	if err := store.preflight(request.Actor, permissionTaskClaim); err != nil {
		return ClaimResult{}, err
	}
	if e := store.register(ctx, request.Actor.OwnerID, request.Actor.RecoveryEpoch, "claim", string(request.AttemptID), request); e != nil {
		return ClaimResult{}, e
	}
	store.checkpoint("preflight", nil)
	trace := make([]string, 0, 12)
	tx, finish, err := store.beginAuthorized(ctx, request.Actor)
	if err != nil {
		return ClaimResult{}, err
	}
	defer finish()
	if err := lockActor(ctx, tx, request.Actor, &trace); err != nil {
		return ClaimResult{}, err
	}
	snapshot, err := store.authorize(ctx, tx, request.Actor, permissionTaskClaim)
	if err != nil {
		return ClaimResult{}, withLockTrace(err, trace)
	}
	initialHint, err := readAssignmentHint(ctx, tx, request.Actor.OwnerID, request.DispatchID)
	newPull := pull && errors.Is(err, sql.ErrNoRows)
	if newPull {
		a := request.Actor
		initialHint = assignmentHint{projectID: a.ProjectID, taskID: a.TaskID, workflowID: a.WorkflowID, agentID: a.AgentID, instanceBindingKey: snapshot.InstanceBindingKey, recoveryEpoch: a.RecoveryEpoch, status: "offered"}
		_, initialHint.authorizationRaw, err = digestJSON(snapshot)
		if err != nil {
			return ClaimResult{}, err
		}
		err = tx.QueryRowContext(ctx, `SELECT w.graph_rev,t.generation FROM workflows w JOIN tasks t USING(owner_id,workflow_id) WHERE t.owner_id=$1 AND t.task_id=$2 AND w.workflow_id=$3 AND t.current_dispatch_id IS NULL AND t.active_lease_id IS NULL AND t.status='ready'`, a.OwnerID, a.TaskID, a.WorkflowID).Scan(&initialHint.graphRevision, &initialHint.generation)
		if errors.Is(err, sql.ErrNoRows) {
			return ClaimResult{}, nil
		}
	} else if pull && err == nil {
		var marker struct{ Pull bool }
		if json.Unmarshal(initialHint.authorizationRaw, &marker) != nil || !marker.Pull {
			return ClaimResult{}, nil
		}
	}
	if errors.Is(err, sql.ErrNoRows) {
		return ClaimResult{}, operationError(model.ErrorStaleDispatch, trace)
	}
	if err != nil {
		return ClaimResult{}, fmt.Errorf("read dispatch hint: %w", err)
	}
	if initialHint.agentID != request.Actor.AgentID || initialHint.taskID != request.Actor.TaskID || initialHint.projectID != request.Actor.ProjectID || initialHint.workflowID != request.Actor.WorkflowID {
		return ClaimResult{}, operationError(model.ErrorPermissionDenied, trace)
	}
	if err := validateDispatchAuthorization(initialHint.authorizationRaw, snapshot); err != nil {
		return ClaimResult{}, withLockTrace(err, trace)
	}
	workflowProject, workflowStatus, graphRevision, err := lockWorkflow(ctx, tx, request.Actor.OwnerID, initialHint.workflowID, &trace)
	if errors.Is(err, sql.ErrNoRows) {
		return ClaimResult{}, operationError(model.ErrorStaleDispatch, trace)
	}
	if err != nil {
		return ClaimResult{}, err
	}
	if workflowProject != initialHint.projectID || (workflowStatus != "open" && workflowStatus != "running") || graphRevision != initialHint.graphRevision {
		return ClaimResult{}, operationError(model.ErrorStaleDispatch, trace)
	}
	resourceDomain, cardVersion, err := lockAgentAndInstance(ctx, tx, request.Actor, &trace)
	if errors.Is(err, sql.ErrNoRows) {
		return ClaimResult{}, operationError(model.ErrorAuthorizationChanged, trace)
	}
	if err != nil {
		return ClaimResult{}, err
	}
	store.checkpoint("claim_receipt", trace)
	requestDigest, _, err := digestJSON(struct {
		DispatchID       model.ID
		LeaseID          model.ID
		AttemptID        model.ID
		LaunchID         model.ID
		SlotID           string
		ProviderRequests []ProviderRequest
		LeaseTTL         int64
	}{request.DispatchID, request.LeaseID, request.AttemptID, request.LaunchID, request.SlotID, request.ProviderRequests, int64(request.LeaseTTL)})
	if err != nil {
		return ClaimResult{}, fmt.Errorf("digest claim request: %w", err)
	}
	scope := "dispatch/" + string(request.DispatchID)
	if replay, found, err := readCommandReceipt(ctx, tx, request.Actor, snapshot, "claim", scope, request.IdempotencyKey, requestDigest, true); err != nil {
		return ClaimResult{}, withLockTrace(err, trace)
	} else if found {
		var response ClaimResult
		if err := json.Unmarshal(replay, &response); err != nil {
			return ClaimResult{}, fmt.Errorf("decode claim receipt: %w", err)
		}
		response.Replayed = true
		response.LockTrace = append([]string(nil), trace...)
		if err := commitAuthorized(ctx, tx, request.Actor, time.Time{}, "", trace); err != nil {
			return ClaimResult{}, fmt.Errorf("commit claim receipt read: %w", err)
		}
		return response, nil
	}

	var slotStatus string
	var slotAttempt sql.NullString
	var slotInstance sql.NullString
	var slotGeneration sql.NullInt64
	err = tx.QueryRowContext(ctx, `SELECT status, attempt_id, instance_id, instance_generation
FROM physical_slots WHERE owner_id = $1 AND resource_domain = $2 AND slot_id = $3 AND EXISTS(SELECT FROM resource_owners WHERE owner_id=$1 AND resource_domain=$2 AND isolation_ref<>'') FOR UPDATE`, request.Actor.OwnerID, resourceDomain, request.SlotID).
		Scan(&slotStatus, &slotAttempt, &slotInstance, &slotGeneration)
	if errors.Is(err, sql.ErrNoRows) {
		return ClaimResult{}, operationError(model.ErrorPermissionDenied, trace)
	}
	if err != nil {
		return ClaimResult{}, fmt.Errorf("lock physical slot: %w", err)
	}
	trace = append(trace, "physical_slot/"+resourceDomain+"/"+request.SlotID)

	definitionRevisionHint, taskGenerationHint, err := readTaskDefinitionHint(ctx, tx, request.Actor.OwnerID, initialHint.taskID)
	if errors.Is(err, sql.ErrNoRows) {
		return ClaimResult{}, operationError(model.ErrorStaleDispatch, trace)
	}
	if err != nil {
		return ClaimResult{}, fmt.Errorf("read Task definition budget hint: %w", err)
	}
	if taskGenerationHint != initialHint.generation {
		return ClaimResult{}, operationError(model.ErrorStaleDispatch, trace)
	}
	needs, err := readBudgetNeeds(ctx, tx, request.Actor.OwnerID, initialHint.taskID, definitionRevisionHint)
	if err != nil {
		return ClaimResult{}, err
	}
	if !validBudgetNeeds(needs, request.Actor) {
		return ClaimResult{}, operationError(model.ErrorQuotaExceeded, trace)
	}
	ledgers := make([]budgetLedgerState, 0, len(needs))
	for _, need := range needs {
		var ledger budgetLedgerState
		ledger.need = need
		err := tx.QueryRowContext(ctx, `SELECT limit_units, reserved_units, consumed_units FROM budget_ledgers
WHERE owner_id = $1 AND scope_type = $2 AND scope_id = $3 AND period_key = $4 FOR UPDATE`, request.Actor.OwnerID, need.ScopeType, need.ScopeID, need.PeriodKey).
			Scan(&ledger.limitUnits, &ledger.reservedUnits, &ledger.consumedUnits)
		if errors.Is(err, sql.ErrNoRows) {
			return ClaimResult{}, operationError(model.ErrorQuotaExceeded, trace)
		}
		if err != nil {
			return ClaimResult{}, fmt.Errorf("lock budget ledger %s/%s/%s: %w", need.ScopeType, need.ScopeID, need.PeriodKey, err)
		}
		trace = append(trace, "budget/"+need.ScopeType+"/"+string(need.ScopeID)+"/"+need.PeriodKey)
		var frozen bool
		err = tx.QueryRowContext(ctx, `SELECT EXISTS (SELECT 1 FROM budget_request_reservations b JOIN budget_requests r USING(owner_id,request_id) WHERE b.owner_id=$1 AND b.ledger_key=$2 AND b.status='unknown' AND b.confirmed_units>r.requested_units)`, request.Actor.OwnerID, need.ScopeType+"/"+string(need.ScopeID)+"/"+need.PeriodKey).Scan(&frozen)
		if err != nil {
			return ClaimResult{}, err
		}
		if frozen || ledger.consumedUnits < 0 || ledger.reservedUnits < 0 || ledger.limitUnits < ledger.consumedUnits || need.Units > ledger.limitUnits-ledger.consumedUnits-ledger.reservedUnits {
			return ClaimResult{}, operationError(model.ErrorQuotaExceeded, trace)
		}
		ledgers = append(ledgers, ledger)
	}

	if newPull {
		a := request.Actor
		err = tx.QueryRowContext(ctx, `INSERT INTO assignments(owner_id,dispatch_id,project_id,workflow_id,task_id,generation,round_id,graph_rev,agent_id,instance_binding_key,recovery_epoch,dispatch_expires_at,status,authorization_binding)
 SELECT owner_id,$2,$3,workflow_id,task_id,generation,round_id,$6,$7,$8,$9,clock_timestamp()+interval '1 minute','offered',$10::jsonb||'{"Pull":true}'::jsonb FROM tasks WHERE owner_id=$1 AND workflow_id=$4 AND task_id=$5 AND current_dispatch_id IS NULL AND generation=$11
 RETURNING authorization_binding,dispatch_expires_at`, a.OwnerID, request.DispatchID, a.ProjectID, a.WorkflowID, a.TaskID, graphRevision, a.AgentID, snapshot.InstanceBindingKey, a.RecoveryEpoch, initialHint.authorizationRaw, initialHint.generation).Scan(&initialHint.authorizationRaw, &initialHint.expiresAt)
		if errors.Is(err, sql.ErrNoRows) {
			return ClaimResult{}, nil
		}
		if err != nil {
			return ClaimResult{}, err
		}
		r, e := tx.ExecContext(ctx, `UPDATE tasks SET current_dispatch_id=$3,current_dispatch_generation=generation WHERE owner_id=$1 AND task_id=$2 AND current_dispatch_id IS NULL AND active_lease_id IS NULL AND status='ready'`, a.OwnerID, a.TaskID, request.DispatchID)
		if e != nil {
			return ClaimResult{}, e
		}
		if requireOneRow(r, "pull route") != nil {
			return ClaimResult{}, nil
		}
	}
	lockedHint, err := lockAssignment(ctx, tx, request.Actor.OwnerID, request.DispatchID, &trace)
	if errors.Is(err, sql.ErrNoRows) {
		return ClaimResult{}, operationError(model.ErrorStaleDispatch, trace)
	}
	if err != nil {
		return ClaimResult{}, err
	}
	if lockedHint.agentID != request.Actor.AgentID {
		return ClaimResult{}, operationError(model.ErrorPermissionDenied, trace)
	}
	if err := validateDispatchAuthorization(lockedHint.authorizationRaw, snapshot); err != nil {
		return ClaimResult{}, withLockTrace(err, trace)
	}
	if lockedHint.status == "claimed" {
		return ClaimResult{}, operationError(model.ErrorAlreadyClaimed, trace)
	}
	if !sameAssignmentHint(initialHint, lockedHint) {
		return ClaimResult{}, operationError(model.ErrorStaleDispatch, trace)
	}
	var taskStatus string
	var taskGeneration, taskDefinitionRevision, taskFence int64
	var currentDispatch sql.NullString
	var currentDispatchGeneration sql.NullInt64
	var activeLease sql.NullString
	err = tx.QueryRowContext(ctx, `SELECT status, generation, definition_rev, fence,
current_dispatch_id, current_dispatch_generation, active_lease_id
FROM tasks WHERE owner_id = $1 AND task_id = $2 AND workflow_id=$3 FOR UPDATE`, request.Actor.OwnerID, lockedHint.taskID, lockedHint.workflowID).
		Scan(&taskStatus, &taskGeneration, &taskDefinitionRevision, &taskFence, &currentDispatch, &currentDispatchGeneration, &activeLease)
	if errors.Is(err, sql.ErrNoRows) {
		return ClaimResult{}, operationError(model.ErrorStaleDispatch, trace)
	}
	if err != nil {
		return ClaimResult{}, fmt.Errorf("lock task row: %w", err)
	}
	trace = append(trace, "task/"+string(lockedHint.taskID))
	var sameRound bool
	if err = tx.QueryRowContext(ctx, `SELECT d.round_id IS NOT DISTINCT FROM t.round_id AND `+currentRound+` FROM assignments d JOIN tasks t USING(owner_id,task_id) WHERE d.owner_id=$1 AND d.dispatch_id=$2`, request.Actor.OwnerID, request.DispatchID).Scan(&sameRound); err != nil {
		return ClaimResult{}, err
	}
	if !sameRound {
		return ClaimResult{}, operationError(model.ErrorStaleDispatch, trace)
	}
	if taskStatus != "ready" || taskGeneration != lockedHint.generation || taskDefinitionRevision != definitionRevisionHint || !currentDispatch.Valid || currentDispatch.String != string(request.DispatchID) || !currentDispatchGeneration.Valid || currentDispatchGeneration.Int64 != lockedHint.generation || activeLease.Valid {
		return ClaimResult{}, operationError(model.ErrorAlreadyClaimed, trace)
	}
	if taskFence == int64(^uint64(0)>>1) {
		return ClaimResult{}, operationError(model.ErrorBlocked, trace)
	}
	if slotStatus != "free" || slotAttempt.Valid || slotInstance.Valid || slotGeneration.Valid {
		return ClaimResult{}, operationError(model.ErrorAlreadyClaimed, trace)
	}
	if lockedHint.status != "offered" || lockedHint.recoveryEpoch != request.Actor.RecoveryEpoch {
		return ClaimResult{}, operationError(model.ErrorStaleDispatch, trace)
	}
	if lockedHint.instanceBindingKey != "unbound" && lockedHint.instanceBindingKey != snapshot.InstanceBindingKey {
		return ClaimResult{}, operationError(model.ErrorAuthorizationChanged, trace)
	}
	definitionBudget, err := readBudgetNeeds(ctx, tx, request.Actor.OwnerID, lockedHint.taskID, taskDefinitionRevision)
	if err != nil {
		return ClaimResult{}, err
	}
	if !sameBudgetNeeds(needs, definitionBudget) {
		return ClaimResult{}, operationError(model.ErrorStaleDispatch, trace)
	}

	var offered struct {
		Card       int64 `json:"card_version"`
		Definition int64 `json:"definition_rev"`
	}
	if json.Unmarshal(lockedHint.authorizationRaw, &offered) != nil || offered.Card != 0 && (offered.Card != cardVersion || offered.Definition != taskDefinitionRevision) {
		return ClaimResult{}, operationError(model.ErrorStaleDispatch, trace)
	}
	if err = cardEligible(ctx, tx, request.Actor, cardVersion, taskDefinitionRevision); err != nil {
		return ClaimResult{}, err
	}
	inputID, err := model.NewID()
	if err != nil {
		return ClaimResult{}, fmt.Errorf("generate Input ID: %w", err)
	}
	fence := taskFence + 1
	source, err := inputSource(ctx, tx, request.Actor)
	if err != nil {
		return ClaimResult{}, err
	}
	inputPayload := map[string]any{
		"source": source, "workflow_id": request.Actor.WorkflowID, "card_version": cardVersion,
		"task_id": lockedHint.taskID, "generation": lockedHint.generation,
		"definition_revision": taskDefinitionRevision, "dispatch_id": request.DispatchID,
		"authorization": snapshot,
	}
	inputDigest, inputJSON, err := digestJSON(inputPayload)
	if err != nil {
		return ClaimResult{}, fmt.Errorf("digest sealed Input: %w", err)
	}
	if err := tx.QueryRowContext(ctx, `INSERT INTO inputs (owner_id, input_id, task_id, generation, definition_rev, payload, digest)
VALUES ($1, $2, $3, $4, $5, $6, $7) ON CONFLICT(owner_id,task_id,generation) DO UPDATE SET digest=inputs.digest WHERE inputs.definition_rev=excluded.definition_rev AND inputs.payload->'source'=excluded.payload->'source' RETURNING input_id`, request.Actor.OwnerID, inputID, lockedHint.taskID, lockedHint.generation, taskDefinitionRevision, inputJSON, inputDigest).Scan(&inputID); err != nil {
		return ClaimResult{}, fmt.Errorf("save sealed Input: %w", err)
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO attempts
(owner_id, attempt_id, task_id, generation, fence, input_id, agent_id, card_version, instance_id, instance_generation, launch_id, status)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, 'leased')`, request.Actor.OwnerID, request.AttemptID, lockedHint.taskID, lockedHint.generation, fence, inputID, request.Actor.AgentID, cardVersion, request.Actor.InstanceID, request.Actor.InstanceGeneration, request.LaunchID); err != nil {
		return ClaimResult{}, fmt.Errorf("create execution Attempt: %w", err)
	}
	permissionCeiling, err := json.Marshal(snapshot)
	if err != nil {
		return ClaimResult{}, fmt.Errorf("encode lease permission ceiling: %w", err)
	}
	if _, err = tx.ExecContext(ctx, `DELETE FROM leases l USING attempts a WHERE l.owner_id=$1 AND l.task_id=$2 AND l.expires_at<=clock_timestamp() AND a.owner_id=l.owner_id AND a.attempt_id=l.attempt_id AND a.status IN ('suspended','expired','failed','completed','revoked')`, request.Actor.OwnerID, lockedHint.taskID); err != nil {
		return ClaimResult{}, err
	}
	if _, err = tx.ExecContext(ctx, `UPDATE parent_yields y SET status='consumed',consumed_attempt_id=$3 FROM tasks t WHERE y.owner_id=$1 AND y.parent_task_id=$2 AND y.status='ready' AND t.owner_id=y.owner_id AND t.task_id=y.parent_task_id AND y.round_id=t.round_id AND y.parent_generation=t.generation`, request.Actor.OwnerID, lockedHint.taskID, request.AttemptID); err != nil {
		return ClaimResult{}, err
	}
	var expiresAt time.Time
	if err := tx.QueryRowContext(ctx, `INSERT INTO leases
(owner_id, lease_id, task_id, attempt_id, agent_id, instance_id, instance_generation, fence,
credential_id, grant_binding_key, permission_ceiling, expires_at)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, clock_timestamp()+$12*interval '1 microsecond') RETURNING expires_at`, request.Actor.OwnerID, request.LeaseID, lockedHint.taskID, request.AttemptID, request.Actor.AgentID, request.Actor.InstanceID, request.Actor.InstanceGeneration, fence, request.Actor.CredentialID, snapshot.GrantBindingKey, permissionCeiling, request.LeaseTTL.Microseconds()).Scan(&expiresAt); err != nil {
		return ClaimResult{}, fmt.Errorf("create logical lease: %w", err)
	}
	if _, err := tx.ExecContext(ctx, `UPDATE physical_slots SET status = 'occupied', stop_evidence_ref='', isolation_evidence_ref='', instance_id = $1,
instance_generation = $2, attempt_id = $3, updated_at = now()
WHERE owner_id = $4 AND resource_domain = $5 AND slot_id = $6`, request.Actor.InstanceID, request.Actor.InstanceGeneration, request.AttemptID, request.Actor.OwnerID, resourceDomain, request.SlotID); err != nil {
		return ClaimResult{}, fmt.Errorf("reserve physical slot: %w", err)
	}
	if err := reserveBudgetLedgers(ctx, tx, request.Actor.OwnerID, request.AttemptID, ledgers, request.ProviderRequests); err != nil {
		return ClaimResult{}, err
	}
	if _, err := tx.ExecContext(ctx, `UPDATE assignments SET status = 'claimed', claim_lease_id = $1, updated_at = now()
WHERE owner_id = $2 AND dispatch_id = $3`, request.LeaseID, request.Actor.OwnerID, request.DispatchID); err != nil {
		return ClaimResult{}, fmt.Errorf("claim dispatch: %w", err)
	}
	if _, err := tx.ExecContext(ctx, `UPDATE tasks SET fence = $1, claim_lease_id = $2, active_lease_id = $2, updated_at = now()
WHERE owner_id = $3 AND task_id = $4`, fence, request.LeaseID, request.Actor.OwnerID, lockedHint.taskID); err != nil {
		return ClaimResult{}, fmt.Errorf("store active lease pointer: %w", err)
	}
	list, err := children(ctx, tx, request.Actor)
	if err != nil {
		return ClaimResult{}, err
	}
	result := ClaimResult{Children: list, TaskID: lockedHint.taskID, DispatchID: request.DispatchID, LeaseID: request.LeaseID, AttemptID: request.AttemptID, Fence: fence}
	if err := writeCommandReceipt(ctx, tx, request.Actor, snapshot, "claim", scope, request.IdempotencyKey, requestDigest, "dispatch", request.DispatchID, lockedHint.generation, request.AttemptID, result); err != nil {
		return ClaimResult{}, err
	}
	if err := appendA3A4Event(ctx, tx, request.Actor.OwnerID, request.Actor.WorkflowID, request.Actor.AgentID, request.Actor.RecoveryEpoch, "dispatch.claimed", fence, map[string]any{"dispatch_id": request.DispatchID, "task_id": lockedHint.taskID, "lease_id": request.LeaseID, "attempt_id": request.AttemptID}, &trace); err != nil {
		return ClaimResult{}, err
	}
	result.LockTrace = append([]string(nil), trace...)
	store.checkpoint("claim", trace)
	deadline, code := lockedHint.expiresAt, model.ErrorStaleDispatch
	if expiresAt.Before(deadline) {
		deadline, code = expiresAt, model.ErrorStaleLease
	}
	if err := commitAuthorized(ctx, tx, request.Actor, deadline, code, trace); err != nil {
		return ClaimResult{}, fmt.Errorf("commit claim: %w", err)
	}
	return result, nil
}

func readAssignmentHint(ctx context.Context, tx *sql.Tx, ownerID, dispatchID model.ID) (assignmentHint, error) {
	var hint assignmentHint
	err := tx.QueryRowContext(ctx, `SELECT project_id, workflow_id, task_id, agent_id, generation, graph_rev,
instance_binding_key, recovery_epoch, dispatch_expires_at, status, authorization_binding
FROM assignments WHERE owner_id = $1 AND dispatch_id = $2`, ownerID, dispatchID).
		Scan(&hint.projectID, &hint.workflowID, &hint.taskID, &hint.agentID, &hint.generation, &hint.graphRevision,
			&hint.instanceBindingKey, &hint.recoveryEpoch, &hint.expiresAt, &hint.status, &hint.authorizationRaw)
	return hint, err
}

func lockWorkflow(ctx context.Context, tx *sql.Tx, ownerID, workflowID model.ID, trace *[]string) (model.ID, string, int64, error) {
	var projectID model.ID
	var status string
	var graphRevision int64
	err := tx.QueryRowContext(ctx, `SELECT project_id, status, graph_rev FROM workflows
WHERE owner_id = $1 AND workflow_id = $2 FOR SHARE`, ownerID, workflowID).Scan(&projectID, &status, &graphRevision)
	if err == nil {
		*trace = append(*trace, "workflow/"+string(workflowID))
	}
	return projectID, status, graphRevision, err
}

func lockAgentAndInstance(ctx context.Context, tx *sql.Tx, actor A3A4Actor, trace *[]string) (string, int64, error) {
	var currentCardVersion int64
	var agentStatus string
	err := tx.QueryRowContext(ctx, `SELECT current_card_version, status FROM agents
WHERE owner_id = $1 AND agent_id = $2 FOR SHARE`, actor.OwnerID, actor.AgentID).Scan(&currentCardVersion, &agentStatus)
	if err != nil {
		return "", 0, err
	}
	*trace = append(*trace, "agent/"+string(actor.AgentID))
	// Serialize repeated commands for the same authenticated instance before reading receipts.
	var status, resourceDomain string
	var generation int64
	err = tx.QueryRowContext(ctx, `SELECT status, resource_domain, generation FROM agent_instances
WHERE owner_id = $1 AND agent_id = $2 AND instance_id = $3 AND (expires_at IS NULL OR expires_at>clock_timestamp()) FOR UPDATE`, actor.OwnerID, actor.AgentID, actor.InstanceID).
		Scan(&status, &resourceDomain, &generation)
	if err != nil {
		return "", 0, err
	}
	*trace = append(*trace, "agent_instance/"+string(actor.InstanceID))
	if agentStatus != "active" || status != "active" || generation != actor.InstanceGeneration {
		return "", 0, operationError(model.ErrorAuthorizationChanged, *trace)
	}
	var cardVersion int64
	if err := tx.QueryRowContext(ctx, `SELECT card_version FROM agent_cards
WHERE owner_id = $1 AND agent_id = $2 AND card_version = $3`, actor.OwnerID, actor.AgentID, currentCardVersion).Scan(&cardVersion); err != nil {
		return "", 0, fmt.Errorf("read current agent Card version: %w", err)
	}
	if cardVersion != currentCardVersion {
		return "", 0, operationError(model.ErrorAuthorizationChanged, *trace)
	}
	return resourceDomain, currentCardVersion, nil
}

func readTaskDefinitionHint(ctx context.Context, tx *sql.Tx, ownerID, taskID model.ID) (int64, int64, error) {
	var generation, definitionRevision int64
	err := tx.QueryRowContext(ctx, `SELECT generation, definition_rev FROM tasks
WHERE owner_id = $1 AND task_id = $2`, ownerID, taskID).Scan(&generation, &definitionRevision)
	return definitionRevision, generation, err
}

func readBudgetNeeds(ctx context.Context, tx *sql.Tx, ownerID, taskID model.ID, definitionRevision int64) ([]BudgetNeed, error) {
	var raw []byte
	err := tx.QueryRowContext(ctx, `SELECT budget FROM task_defs
WHERE owner_id = $1 AND task_id = $2 AND definition_rev = $3`, ownerID, taskID, definitionRevision).Scan(&raw)
	if err != nil {
		return nil, fmt.Errorf("read task budget definition: %w", err)
	}
	if strings.TrimSpace(string(raw)) == "{}" || strings.TrimSpace(string(raw)) == "null" || len(raw) == 0 {
		return nil, nil
	}
	var needs []BudgetNeed
	if err := json.Unmarshal(raw, &needs); err != nil {
		return nil, fmt.Errorf("decode task budget definition: %w", err)
	}
	for _, need := range needs {
		if need.ScopeType == "" || need.ScopeID == "" || need.PeriodKey == "" || need.Units <= 0 {
			return nil, operationError(model.ErrorInvalidArgument, nil)
		}
	}
	sort.Slice(needs, func(i, j int) bool { return budgetNeedKey(needs[i]) < budgetNeedKey(needs[j]) })
	for index := 1; index < len(needs); index++ {
		if budgetNeedKey(needs[index]) == budgetNeedKey(needs[index-1]) {
			return nil, operationError(model.ErrorInvalidArgument, nil)
		}
	}
	return needs, nil
}

func budgetNeedKey(need BudgetNeed) string {
	return need.ScopeType + "\x00" + string(need.ScopeID) + "\x00" + need.PeriodKey
}

func sameBudgetNeeds(left, right []BudgetNeed) bool {
	if len(left) != len(right) {
		return false
	}
	for index := range left {
		if left[index] != right[index] {
			return false
		}
	}
	return true
}

func lockAssignment(ctx context.Context, tx *sql.Tx, ownerID, dispatchID model.ID, trace *[]string) (assignmentHint, error) {
	var hint assignmentHint
	err := tx.QueryRowContext(ctx, `SELECT project_id, workflow_id, task_id, agent_id, generation, graph_rev,
instance_binding_key, recovery_epoch, dispatch_expires_at, status, authorization_binding
FROM assignments WHERE owner_id = $1 AND dispatch_id = $2 FOR UPDATE`, ownerID, dispatchID).
		Scan(&hint.projectID, &hint.workflowID, &hint.taskID, &hint.agentID, &hint.generation, &hint.graphRevision,
			&hint.instanceBindingKey, &hint.recoveryEpoch, &hint.expiresAt, &hint.status, &hint.authorizationRaw)
	if err == nil {
		*trace = append(*trace, "dispatch/"+string(dispatchID))
	}
	return hint, err
}

func sameAssignmentHint(left, right assignmentHint) bool {
	return left.projectID == right.projectID && left.workflowID == right.workflowID && left.taskID == right.taskID && left.agentID == right.agentID && left.generation == right.generation && left.graphRevision == right.graphRevision && left.instanceBindingKey == right.instanceBindingKey && left.recoveryEpoch == right.recoveryEpoch && left.status == right.status && left.expiresAt.Equal(right.expiresAt) && string(left.authorizationRaw) == string(right.authorizationRaw)
}

type assignmentAuthorization struct {
	CredentialID         model.ID `json:"credential_id"`
	CredentialVersion    int64    `json:"credential_version"`
	WorkflowGrantID      model.ID `json:"workflow_grant_id,omitempty"`
	WorkflowGrantVersion int64    `json:"workflow_grant_version,omitempty"`
	GrantID              model.ID `json:"grant_id"`
	GrantVersion         int64    `json:"grant_version"`
	SessionKey           string   `json:"session_key"`
	SessionVersion       int64    `json:"session_version"`
}

func validateDispatchAuthorization(raw []byte, snapshot authSnapshot) error {
	var binding assignmentAuthorization
	if err := json.Unmarshal(raw, &binding); err != nil {
		return operationError(model.ErrorAuthorizationChanged, nil)
	}
	if binding.GrantID != snapshot.GrantID || binding.GrantVersion != snapshot.GrantVersion ||
		binding.WorkflowGrantID != snapshot.WorkflowGrantID || binding.WorkflowGrantVersion != snapshot.WorkflowGrantVersion ||
		binding.CredentialID != snapshot.CredentialID || binding.CredentialVersion != snapshot.CredentialVersion ||
		binding.SessionKey != "" && binding.SessionKey != snapshot.SessionKey || binding.SessionVersion != snapshot.SessionVersion {
		return operationError(model.ErrorAuthorizationChanged, nil)
	}
	return nil
}

type ProviderRequest struct {
	ID    string
	Units int64
}

func reserveBudgetLedgers(ctx context.Context, tx *sql.Tx, ownerID, attemptID model.ID, ledgers []budgetLedgerState, requests []ProviderRequest) error {
	if len(ledgers) == 0 {
		return nil
	}
	requestID := string(attemptID)
	units := ledgers[0].need.Units
	if len(requests) == 0 {
		requests = []ProviderRequest{{requestID, units}}
	}
	left := units
	for _, q := range requests {
		if q.ID == "" || q.Units <= 0 || q.Units > left {
			return operationError(model.ErrorQuotaExceeded, nil)
		}
		left -= q.Units
		if _, err := tx.ExecContext(ctx, `INSERT INTO budget_requests
(owner_id, request_id, attempt_id, requested_units, status, source_ref)
VALUES ($1, $2, $3, $4, 'reserved', 'loom-claim')`, ownerID, q.ID, attemptID, q.Units); err != nil {
			return fmt.Errorf("save budget request: %w", err)
		}
	}
	if left != 0 {
		return operationError(model.ErrorQuotaExceeded, nil)
	}
	for _, ledger := range ledgers {
		reservationID, err := model.NewID()
		if err != nil {
			return fmt.Errorf("generate budget reservation ID: %w", err)
		}
		key := ledger.need.ScopeType + "/" + string(ledger.need.ScopeID) + "/" + ledger.need.PeriodKey
		if _, err := tx.ExecContext(ctx, `UPDATE budget_ledgers SET reserved_units = reserved_units + $1, updated_at = now()
WHERE owner_id = $2 AND scope_type = $3 AND scope_id = $4 AND period_key = $5`, ledger.need.Units, ownerID, ledger.need.ScopeType, ledger.need.ScopeID, ledger.need.PeriodKey); err != nil {
			return fmt.Errorf("increase budget ledger reservation: %w", err)
		}
		if _, err := tx.ExecContext(ctx, `INSERT INTO budget_reservations
(owner_id, reservation_id, attempt_id, ledger_key, reserved_units, confirmed_units, unknown_units, status, source_ref)
VALUES ($1, $2, $3, $4, $5, 0, 0, 'reserved', $6)`, ownerID, reservationID, attemptID, key, ledger.need.Units, requestID); err != nil {
			return fmt.Errorf("create budget reservation: %w", err)
		}
		for _, q := range requests {
			if _, err := tx.ExecContext(ctx, `INSERT INTO budget_request_reservations
(owner_id, request_id, ledger_key, reserved_units, confirmed_units, unknown_units, status, source_ref)
VALUES ($1, $2, $3, $4, 0, 0, 'reserved', $5)`, ownerID, q.ID, key, q.Units, "loom-claim"); err != nil {
				return fmt.Errorf("create budget request share: %w", err)
			}
		}
	}
	return nil
}

func withLockTrace(err error, trace []string) error {
	var operation *OperationError
	if errors.As(err, &operation) {
		return &OperationError{Code: operation.Code, LockTrace: append([]string(nil), trace...)}
	}
	return err
}

func validBudgetNeeds(needs []BudgetNeed, actor A3A4Actor) bool {
	if len(needs) != 4 {
		return false
	}
	expected := map[string]model.ID{"owner": actor.OwnerID, "project": actor.ProjectID, "workflow": actor.WorkflowID, "task": actor.TaskID}
	for _, need := range needs {
		if need.Units <= 0 || need.ScopeID == "" || expected[need.ScopeType] != need.ScopeID || need.Units != needs[0].Units {
			return false
		}
		delete(expected, need.ScopeType)
	}
	return len(expected) == 0
}

// Check the selected Card under the same lock as admission. A pin cannot
// relax any of the capability or authorization requirements.
func cardEligible(ctx context.Context, tx *sql.Tx, a A3A4Actor, card, definition int64) error {
	var pin, needs, raw []byte
	if e := tx.QueryRowContext(ctx, `SELECT d.pin,d.capability_requirements,c.capabilities FROM task_defs d JOIN agent_cards c USING(owner_id) WHERE d.owner_id=$1 AND d.task_id=$2 AND d.definition_rev=$3 AND c.agent_id=$4 AND c.card_version=$5`, a.OwnerID, a.TaskID, definition, a.AgentID, card).Scan(&pin, &needs, &raw); e != nil {
		return e
	}
	var binding struct {
		Agent string `json:"agent_id"`
	}
	if json.Unmarshal(pin, &binding) != nil || string(pin) != "{}" && binding.Agent != string(a.AgentID) {
		return operationError(model.ErrorPermissionDenied, nil)
	}
	var list []sched.BrowserRequest
	var caps map[string]any
	if json.Unmarshal(needs, &list) != nil || list == nil || json.Unmarshal(raw, &caps) != nil {
		return operationError(model.ErrorInvalidArgument, nil)
	}
	for _, r := range list {
		if sched.CheckBrowser(r, caps) != "" {
			return operationError(model.ErrorPermissionDenied, nil)
		}
	}
	return nil
}
