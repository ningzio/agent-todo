package hub

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"strings"
	"time"

	"github.com/ningzio/agent-todo/loom/internal/platform/postgres"
	"github.com/ningzio/agent-todo/loom/model"
)

type WorkflowRequest struct {
	ProjectID            model.ID          `json:"project_id"`
	Name                 string            `json:"name"`
	Command              []string          `json:"command"`
	Environment          map[string]string `json:"environment,omitempty"`
	RequiredCapabilities []string          `json:"required_capabilities,omitempty"`
}

type TaskBrief struct {
	Name                 string            `json:"name"`
	Command              []string          `json:"command"`
	Environment          map[string]string `json:"environment,omitempty"`
	RequiredCapabilities []string          `json:"required_capabilities,omitempty"`
}

type Workflow struct {
	ID          model.ID `json:"workflow_id"`
	OwnerID     model.ID `json:"owner_id"`
	ProjectID   model.ID `json:"project_id"`
	Status      string   `json:"status"`
	GraphRev    int64    `json:"graph_revision"`
	FinalTaskID model.ID `json:"final_task_id"`
	TaskStatus  string   `json:"task_status"`
	ResultID    model.ID `json:"result_id,omitempty"`
}

func (service *Service) CreateWorkflow(ctx context.Context, principal Principal, request WorkflowRequest) (Workflow, error) {
	return service.createWorkflow(ctx, principal, request, "")
}

// CreateWorkflowIdempotent commits the Workflow and its replay response in one transaction.
func (service *Service) CreateWorkflowIdempotent(ctx context.Context, principal Principal, request WorkflowRequest, key string) (Workflow, error) {
	return service.createWorkflow(ctx, principal, request, key)
}

func (service *Service) createWorkflow(ctx context.Context, principal Principal, request WorkflowRequest, idempotencyKey string) (Workflow, error) {
	if !principal.Allows("workflow.create") || strings.TrimSpace(request.Name) == "" || len(request.Name) > 200 || len(request.Command) == 0 || len(request.Command) > 64 {
		return Workflow{}, ErrForbidden
	}
	if _, err := model.ParseID(string(request.ProjectID)); err != nil {
		return Workflow{}, ErrForbidden
	}
	for _, item := range request.Command {
		if item == "" || strings.IndexByte(item, 0) >= 0 || len(item) > 4096 {
			return Workflow{}, ErrForbidden
		}
	}
	for name, value := range request.Environment {
		if name == "" || strings.ContainsAny(name, "=\x00") || strings.IndexByte(value, 0) >= 0 || len(name)+len(value) > 8192 {
			return Workflow{}, ErrForbidden
		}
	}
	for _, capability := range request.RequiredCapabilities {
		if strings.TrimSpace(capability) == "" || len(capability) > 200 {
			return Workflow{}, ErrForbidden
		}
	}
	if _, err := service.ensureProjectGrant(ctx, principal, request.ProjectID); err != nil {
		return Workflow{}, err
	}
	digest, err := requestDigest(request)
	if err != nil {
		return Workflow{}, err
	}
	workflowID, err := model.NewID()
	if err != nil {
		return Workflow{}, err
	}
	taskID, err := model.NewID()
	if err != nil {
		return Workflow{}, err
	}
	brief := TaskBrief{Name: request.Name, Command: append([]string(nil), request.Command...), Environment: request.Environment, RequiredCapabilities: request.RequiredCapabilities}
	briefRaw, err := json.Marshal(brief)
	if err != nil {
		return Workflow{}, err
	}
	acceptance := json.RawMessage(`{"exit_code":0}`)
	period := time.Now().UTC().Format("2006-01-02")
	needs := []postgres.BudgetNeed{
		{ScopeType: "owner", ScopeID: principal.OwnerID, PeriodKey: period, Units: 1},
		{ScopeType: "project", ScopeID: request.ProjectID, PeriodKey: period, Units: 1},
		{ScopeType: "workflow", ScopeID: workflowID, PeriodKey: period, Units: 1},
		{ScopeType: "task", ScopeID: taskID, PeriodKey: period, Units: 1},
	}
	budget, err := json.Marshal(needs)
	if err != nil {
		return Workflow{}, err
	}
	tx, err := service.db.BeginTx(ctx, nil)
	if err != nil {
		return Workflow{}, err
	}
	defer func() { _ = tx.Rollback() }()
	if idempotencyKey != "" {
		replay, found, err := beginIdempotent(ctx, tx, principal.OwnerID, principal.AgentID, "workflow.create", idempotencyKey, digest)
		if err != nil {
			return Workflow{}, err
		}
		if found {
			var workflow Workflow
			if err := json.Unmarshal(replay, &workflow); err != nil {
				return Workflow{}, fmt.Errorf("decode workflow creation receipt: %w", err)
			}
			if err := tx.Commit(); err != nil {
				return Workflow{}, err
			}
			return workflow, nil
		}
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO workflows(owner_id,workflow_id,project_id,status,graph_rev,final_task_id,node_count)
VALUES($1,$2,$3,'running',1,$4,1)`, principal.OwnerID, workflowID, request.ProjectID, taskID); err != nil {
		return Workflow{}, fmt.Errorf("create Workflow: %w", err)
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO tasks(owner_id,task_id,workflow_id,status,generation,definition_rev)
VALUES($1,$2,$3,'ready',1,1)`, principal.OwnerID, taskID, workflowID); err != nil {
		return Workflow{}, fmt.Errorf("create root Task: %w", err)
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO task_defs(owner_id,task_id,definition_rev,workflow_id,task_type,brief,acceptance,budget,capability_requirements)
VALUES($1,$2,1,$3,'command',$4,$5,$6,'[]')`, principal.OwnerID, taskID, workflowID, briefRaw, []byte(acceptance), budget); err != nil {
		return Workflow{}, fmt.Errorf("create Task definition: %w", err)
	}
	for _, need := range needs {
		if _, err := tx.ExecContext(ctx, `INSERT INTO budget_ledgers(owner_id,scope_type,scope_id,period_key,limit_units)
VALUES($1,$2,$3,$4,$5) ON CONFLICT(owner_id,scope_type,scope_id,period_key) DO NOTHING`, principal.OwnerID, need.ScopeType, need.ScopeID, need.PeriodKey, int64(math.MaxInt64)); err != nil {
			return Workflow{}, fmt.Errorf("create budget ledger: %w", err)
		}
	}
	if err := appendHostEvent(ctx, tx, principal.OwnerID, workflowID, taskID, principal.AgentID, service.epoch, "workflow.created", 1, map[string]any{"workflow_id": workflowID, "task_id": taskID}); err != nil {
		return Workflow{}, err
	}
	workflow := Workflow{ID: workflowID, OwnerID: principal.OwnerID, ProjectID: request.ProjectID, Status: "running", GraphRev: 1, FinalTaskID: taskID, TaskStatus: "ready"}
	if idempotencyKey != "" {
		if err := finishIdempotent(ctx, tx, principal.OwnerID, principal.AgentID, "workflow.create", idempotencyKey, workflow); err != nil {
			return Workflow{}, err
		}
	}
	if err := tx.Commit(); err != nil {
		return Workflow{}, fmt.Errorf("commit Workflow: %w", err)
	}
	return workflow, nil
}

func (service *Service) GetWorkflow(ctx context.Context, principal Principal, workflowID model.ID) (Workflow, error) {
	if !principal.Allows("workflow.read") {
		return Workflow{}, ErrForbidden
	}
	var workflow Workflow
	err := service.db.QueryRowContext(ctx, `SELECT w.workflow_id,w.owner_id,w.project_id,w.status,w.graph_rev,w.final_task_id,
coalesce(t.status,''),coalesce(t.current_result_id::text,'') FROM workflows w LEFT JOIN tasks t ON t.owner_id=w.owner_id AND t.task_id=w.final_task_id
WHERE w.owner_id=$1 AND w.workflow_id=$2`, principal.OwnerID, workflowID).Scan(&workflow.ID, &workflow.OwnerID, &workflow.ProjectID, &workflow.Status, &workflow.GraphRev, &workflow.FinalTaskID, &workflow.TaskStatus, &workflow.ResultID)
	if errors.Is(err, sql.ErrNoRows) {
		return Workflow{}, ErrNotFound
	}
	if err != nil {
		return Workflow{}, err
	}
	grant, err := service.projectGrant(ctx, principal, workflow.ProjectID)
	if errors.Is(err, sql.ErrNoRows) || err == nil && grant.Status != "active" {
		return Workflow{}, ErrNotFound
	}
	if err != nil {
		return Workflow{}, err
	}
	return workflow, nil
}

func (service *Service) CancelWorkflow(ctx context.Context, principal Principal, workflowID, instanceID model.ID, generation int64) error {
	if !principal.Allows("workflow.cancel") || !principal.Allows("task.cancel") {
		return ErrForbidden
	}
	var taskID model.ID
	if err := service.db.QueryRowContext(ctx, `SELECT final_task_id FROM workflows WHERE owner_id=$1 AND workflow_id=$2`, principal.OwnerID, workflowID).Scan(&taskID); errors.Is(err, sql.ErrNoRows) {
		return ErrNotFound
	} else if err != nil {
		return err
	}
	actor, err := service.prepareActor(ctx, principal, taskID, instanceID, generation)
	if err != nil {
		return err
	}
	return service.kernel.Interrupt(ctx, actor, "", true)
}

func (service *Service) ensureProjectGrant(ctx context.Context, principal Principal, projectID model.ID) (postgres.GrantState, error) {
	if _, err := model.ParseID(string(projectID)); err != nil {
		return postgres.GrantState{}, ErrForbidden
	}
	grant, err := service.projectGrant(ctx, principal, projectID)
	if err == nil {
		if grant.Status != "active" {
			return postgres.GrantState{}, ErrForbidden
		}
		return grant, nil
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return postgres.GrantState{}, err
	}
	grantID, err := model.NewID()
	if err != nil {
		return postgres.GrantState{}, err
	}
	grant, err = service.kernel.CreateGrant(ctx, postgres.GrantSpec{OwnerID: principal.OwnerID, GrantID: grantID, ProjectID: projectID, AgentID: principal.AgentID, Actions: kernelScopes, ActorID: principal.OwnerID, RecoveryEpoch: service.epoch})
	if err == nil {
		return grant, nil
	}
	if state, readErr := service.projectGrant(ctx, principal, projectID); readErr == nil && state.Status == "active" {
		return state, nil
	}
	return postgres.GrantState{}, err
}

func (service *Service) projectGrant(ctx context.Context, principal Principal, projectID model.ID) (postgres.GrantState, error) {
	var grant postgres.GrantState
	err := service.db.QueryRowContext(ctx, `SELECT grant_id,generation,version,status FROM grants WHERE owner_id=$1 AND project_id=$2 AND workflow_id IS NULL AND subject_key=$3 AND scope_key=$4`, principal.OwnerID, projectID, "agent/"+string(principal.AgentID), "project/"+string(projectID)).Scan(&grant.GrantID, &grant.Generation, &grant.Version, &grant.Status)
	return grant, err
}

func appendHostEvent(ctx context.Context, tx *sql.Tx, ownerID, workflowID, taskID, actorID model.ID, epoch, kind string, revision int64, payload any) error {
	encoded, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO event_counters(owner_id,stream_id,recovery_epoch,next_sequence)
VALUES($1,'root',$2,1) ON CONFLICT(owner_id,stream_id) DO NOTHING`, ownerID, epoch); err != nil {
		return err
	}
	var sequence int64
	if err := tx.QueryRowContext(ctx, `UPDATE event_counters SET next_sequence=next_sequence+1,updated_at=clock_timestamp()
WHERE owner_id=$1 AND stream_id='root' AND recovery_epoch=$2 RETURNING next_sequence-1`, ownerID, epoch).Scan(&sequence); err != nil {
		return err
	}
	eventID, err := model.NewID()
	if err != nil {
		return err
	}
	_, err = tx.ExecContext(ctx, `INSERT INTO events(owner_id,event_id,recovery_epoch,stream_id,sequence,workflow_id,task_id,actor_id,event_type,schema_version,object_revision,payload)
VALUES($1,$2,$3,'root',$4,$5,$6,$7,$8,1,$9,$10)`, ownerID, eventID, epoch, sequence, workflowID, taskID, actorID, kind, revision, encoded)
	return err
}

func sessionKey(instanceID model.ID) string { return "instance/" + string(instanceID) }

func capabilitiesMatch(required []string, declared map[string]bool) bool {
	for _, capability := range required {
		if !declared[capability] {
			return false
		}
	}
	return true
}

func decodeBrief(raw []byte) (TaskBrief, error) {
	var brief TaskBrief
	if err := json.Unmarshal(raw, &brief); err != nil || len(brief.Command) == 0 {
		return TaskBrief{}, errors.New("invalid persisted command brief")
	}
	return brief, nil
}
