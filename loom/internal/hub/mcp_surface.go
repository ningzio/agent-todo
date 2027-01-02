package hub

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"
	"time"

	"github.com/ningzio/agent-todo/loom/internal/platform/postgres"
	"github.com/ningzio/agent-todo/loom/model"
)

type TaskCreateRequest struct {
	WorkflowID           model.ID          `json:"workflow_id"`
	ExpectedRevision     int64             `json:"expected_revision"`
	Name                 string            `json:"name"`
	Command              []string          `json:"command"`
	Environment          map[string]string `json:"environment,omitempty"`
	RequiredCapabilities []string          `json:"required_capabilities,omitempty"`
}

type TaskInfo struct {
	ID                 model.ID       `json:"task_id"`
	WorkflowID         model.ID       `json:"workflow_id"`
	ProjectID          model.ID       `json:"project_id"`
	Status             string         `json:"status"`
	Generation         int64          `json:"generation"`
	DefinitionRevision int64          `json:"definition_revision"`
	WorkflowRevision   int64          `json:"workflow_revision"`
	Fence              int64          `json:"fence"`
	LeaseID            model.ID       `json:"lease_id,omitempty"`
	AttemptID          model.ID       `json:"attempt_id,omitempty"`
	ResultID           model.ID       `json:"result_id,omitempty"`
	ResultVersion      int64          `json:"result_version,omitempty"`
	Brief              TaskBrief      `json:"brief"`
	Questions          []TaskQuestion `json:"questions,omitempty"`
}

type TaskQuestion struct {
	ID        model.ID  `json:"question_id"`
	AttemptID model.ID  `json:"attempt_id"`
	Fence     int64     `json:"fence"`
	Kind      string    `json:"kind"`
	Body      string    `json:"body"`
	Status    string    `json:"status"`
	CreatedAt time.Time `json:"created_at"`
}

type EventRecord struct {
	ID       model.ID        `json:"event_id"`
	Cursor   int64           `json:"cursor"`
	Workflow model.ID        `json:"workflow_id,omitempty"`
	Task     model.ID        `json:"task_id,omitempty"`
	Type     string          `json:"type"`
	Revision int64           `json:"revision"`
	Payload  json.RawMessage `json:"payload"`
	At       time.Time       `json:"occurred_at"`
}

type EventPage struct {
	Events     []EventRecord `json:"events"`
	NextCursor int64         `json:"next_cursor"`
	HasMore    bool          `json:"has_more"`
}

type TaskActionRequest struct {
	TaskID           model.ID
	WorkflowID       model.ID
	LeaseID          model.ID
	AttemptID        model.ID
	Fence            int64
	ExpectedRevision int64
	InstanceID       model.ID
	Generation       int64
	Message          string
	IdempotencyKey   string
	Sequence         int64
	ResultID         model.ID
	Decision         string
	Acceptance       string
}

func (service *Service) CreateTask(ctx context.Context, principal Principal, request TaskCreateRequest, idempotencyKey string) (TaskInfo, error) {
	if !principal.Allows("task.create") || request.WorkflowID == "" || request.ExpectedRevision < 1 || strings.TrimSpace(request.Name) == "" || len(request.Name) > 200 || len(request.Command) == 0 || len(request.Command) > 64 {
		return TaskInfo{}, ErrForbidden
	}
	for _, value := range request.Command {
		if value == "" || strings.IndexByte(value, 0) >= 0 || len(value) > 4096 {
			return TaskInfo{}, ErrForbidden
		}
	}
	for name, value := range request.Environment {
		if name == "" || strings.ContainsAny(name, "=\x00") || strings.IndexByte(value, 0) >= 0 || len(name)+len(value) > 8192 {
			return TaskInfo{}, ErrForbidden
		}
	}
	for _, capability := range request.RequiredCapabilities {
		if strings.TrimSpace(capability) == "" || len(capability) > 200 {
			return TaskInfo{}, ErrForbidden
		}
	}
	var projectID model.ID
	if err := service.db.QueryRowContext(ctx, `SELECT project_id FROM workflows WHERE owner_id=$1 AND workflow_id=$2`, principal.OwnerID, request.WorkflowID).Scan(&projectID); errors.Is(err, sql.ErrNoRows) {
		return TaskInfo{}, ErrNotFound
	} else if err != nil {
		return TaskInfo{}, err
	}
	if _, err := service.ensureProjectGrant(ctx, principal, projectID); err != nil {
		return TaskInfo{}, err
	}
	digest, err := requestDigest(request)
	if err != nil {
		return TaskInfo{}, err
	}
	taskID, err := model.NewID()
	if err != nil {
		return TaskInfo{}, err
	}
	brief := TaskBrief{Name: request.Name, Command: append([]string(nil), request.Command...), Environment: request.Environment, RequiredCapabilities: request.RequiredCapabilities}
	briefRaw, err := json.Marshal(brief)
	if err != nil {
		return TaskInfo{}, err
	}
	acceptance := json.RawMessage(`{"exit_code":0}`)
	tx, err := service.db.BeginTx(ctx, nil)
	if err != nil {
		return TaskInfo{}, err
	}
	defer func() { _ = tx.Rollback() }()
	replay, found, err := beginIdempotent(ctx, tx, principal.OwnerID, principal.AgentID, "task.create", idempotencyKey, digest)
	if err != nil {
		return TaskInfo{}, err
	}
	if found {
		var result TaskInfo
		if err := json.Unmarshal(replay, &result); err != nil {
			return TaskInfo{}, fmt.Errorf("decode task creation receipt: %w", err)
		}
		if err := tx.Commit(); err != nil {
			return TaskInfo{}, err
		}
		return result, nil
	}
	var revision int64
	var status string
	if err := tx.QueryRowContext(ctx, `SELECT graph_rev,status FROM workflows WHERE owner_id=$1 AND workflow_id=$2 FOR UPDATE`, principal.OwnerID, request.WorkflowID).Scan(&revision, &status); errors.Is(err, sql.ErrNoRows) {
		return TaskInfo{}, ErrNotFound
	} else if err != nil {
		return TaskInfo{}, err
	}
	if revision != request.ExpectedRevision || status != "running" && status != "open" {
		return TaskInfo{}, ErrConflict
	}
	newRevision := revision + 1
	period := time.Now().UTC().Format("2006-01-02")
	needs := []postgres.BudgetNeed{{ScopeType: "owner", ScopeID: principal.OwnerID, PeriodKey: period, Units: 1}, {ScopeType: "project", ScopeID: projectID, PeriodKey: period, Units: 1}, {ScopeType: "workflow", ScopeID: request.WorkflowID, PeriodKey: period, Units: 1}, {ScopeType: "task", ScopeID: taskID, PeriodKey: period, Units: 1}}
	budget, err := json.Marshal(needs)
	if err != nil {
		return TaskInfo{}, err
	}
	capabilities, err := json.Marshal(request.RequiredCapabilities)
	if err != nil {
		return TaskInfo{}, err
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO tasks(owner_id,task_id,workflow_id,status,generation,definition_rev)
VALUES($1,$2,$3,'ready',1,1)`, principal.OwnerID, taskID, request.WorkflowID); err != nil {
		return TaskInfo{}, err
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO task_defs(owner_id,task_id,definition_rev,workflow_id,task_type,brief,acceptance,budget,capability_requirements)
VALUES($1,$2,1,$3,'command',$4,$5,$6,$7)`, principal.OwnerID, taskID, request.WorkflowID, briefRaw, []byte(acceptance), budget, capabilities); err != nil {
		return TaskInfo{}, err
	}
	for _, need := range needs {
		if _, err := tx.ExecContext(ctx, `INSERT INTO budget_ledgers(owner_id,scope_type,scope_id,period_key,limit_units)
VALUES($1,$2,$3,$4,$5) ON CONFLICT(owner_id,scope_type,scope_id,period_key) DO NOTHING`, principal.OwnerID, need.ScopeType, need.ScopeID, need.PeriodKey, int64(^uint64(0)>>1)); err != nil {
			return TaskInfo{}, err
		}
	}
	if _, err := tx.ExecContext(ctx, `UPDATE workflows SET graph_rev=$3,node_count=node_count+1,updated_at=clock_timestamp()
WHERE owner_id=$1 AND workflow_id=$2 AND graph_rev=$4`, principal.OwnerID, request.WorkflowID, newRevision, revision); err != nil {
		return TaskInfo{}, err
	}
	if err := appendHostEvent(ctx, tx, principal.OwnerID, request.WorkflowID, taskID, principal.AgentID, service.epoch, "task.created", newRevision, map[string]any{"workflow_id": request.WorkflowID, "task_id": taskID}); err != nil {
		return TaskInfo{}, err
	}
	info := TaskInfo{ID: taskID, WorkflowID: request.WorkflowID, ProjectID: projectID, Status: "ready", Generation: 1, DefinitionRevision: 1, WorkflowRevision: newRevision, Brief: brief}
	if err := finishIdempotent(ctx, tx, principal.OwnerID, principal.AgentID, "task.create", idempotencyKey, info); err != nil {
		return TaskInfo{}, err
	}
	if err := tx.Commit(); err != nil {
		return TaskInfo{}, err
	}
	return info, nil
}

func (service *Service) GetTask(ctx context.Context, principal Principal, taskID model.ID) (TaskInfo, error) {
	if !principal.Allows("task.read") && !principal.Allows("workflow.read") {
		return TaskInfo{}, ErrForbidden
	}
	var info TaskInfo
	var lease, attempt, resultID sql.NullString
	var briefRaw []byte
	err := service.db.QueryRowContext(ctx, `SELECT t.task_id,t.workflow_id,w.project_id,t.status,t.generation,t.definition_rev,w.graph_rev,t.fence,
t.active_lease_id,l.attempt_id,t.current_result_id,COALESCE(r.version,0),d.brief
FROM tasks t JOIN workflows w USING(owner_id,workflow_id) JOIN task_defs d ON d.owner_id=t.owner_id AND d.task_id=t.task_id AND d.definition_rev=t.definition_rev
LEFT JOIN leases l ON l.owner_id=t.owner_id AND l.lease_id=t.active_lease_id
LEFT JOIN results r ON r.owner_id=t.owner_id AND r.result_id=t.current_result_id
WHERE t.owner_id=$1 AND t.task_id=$2`, principal.OwnerID, taskID).Scan(&info.ID, &info.WorkflowID, &info.ProjectID, &info.Status, &info.Generation, &info.DefinitionRevision, &info.WorkflowRevision, &info.Fence, &lease, &attempt, &resultID, &info.ResultVersion, &briefRaw)
	if errors.Is(err, sql.ErrNoRows) {
		return TaskInfo{}, ErrNotFound
	}
	if err != nil {
		return TaskInfo{}, err
	}
	if err := json.Unmarshal(briefRaw, &info.Brief); err != nil {
		return TaskInfo{}, err
	}
	if lease.Valid {
		info.LeaseID = model.ID(lease.String)
	}
	if attempt.Valid {
		info.AttemptID = model.ID(attempt.String)
	}
	if resultID.Valid {
		info.ResultID = model.ID(resultID.String)
	}
	grant, err := service.projectGrant(ctx, principal, info.ProjectID)
	if errors.Is(err, sql.ErrNoRows) || err == nil && grant.Status != "active" {
		return TaskInfo{}, ErrNotFound
	}
	if err != nil {
		return TaskInfo{}, err
	}
	rows, err := service.db.QueryContext(ctx, `SELECT question_id,attempt_id,fence,kind,body,status,created_at FROM task_questions WHERE owner_id=$1 AND task_id=$2 ORDER BY created_at,question_id`, principal.OwnerID, taskID)
	if err != nil {
		return TaskInfo{}, err
	}
	defer func() { _ = rows.Close() }()
	for rows.Next() {
		var question TaskQuestion
		if err := rows.Scan(&question.ID, &question.AttemptID, &question.Fence, &question.Kind, &question.Body, &question.Status, &question.CreatedAt); err != nil {
			return TaskInfo{}, err
		}
		info.Questions = append(info.Questions, question)
	}
	return info, rows.Err()
}

func (service *Service) ListTasks(ctx context.Context, principal Principal, workflowID, projectID model.ID, offset, limit int) ([]TaskInfo, error) {
	if !principal.Allows("task.list") {
		return nil, ErrForbidden
	}
	if offset < 0 || limit < 1 || limit > 100 {
		return nil, ErrForbidden
	}
	rows, err := service.db.QueryContext(ctx, `SELECT t.task_id,t.workflow_id,w.project_id,t.status,t.generation,t.definition_rev,w.graph_rev,t.fence,
t.active_lease_id,l.attempt_id,t.current_result_id,COALESCE(r.version,0),d.brief
FROM tasks t JOIN workflows w USING(owner_id,workflow_id) JOIN task_defs d ON d.owner_id=t.owner_id AND d.task_id=t.task_id AND d.definition_rev=t.definition_rev
LEFT JOIN leases l ON l.owner_id=t.owner_id AND l.lease_id=t.active_lease_id
LEFT JOIN results r ON r.owner_id=t.owner_id AND r.result_id=t.current_result_id
WHERE t.owner_id=$1 AND ($2::uuid IS NULL OR t.workflow_id=$2) AND ($3::uuid IS NULL OR w.project_id=$3)
AND EXISTS(SELECT FROM grants g WHERE g.owner_id=w.owner_id AND g.project_id=w.project_id AND g.workflow_id IS NULL AND g.subject_key=$6 AND g.status='active')
ORDER BY t.created_at,t.task_id OFFSET $4 LIMIT $5`, principal.OwnerID, nullableID(workflowID), nullableID(projectID), offset, limit, "agent/"+string(principal.AgentID))
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var tasks []TaskInfo
	for rows.Next() {
		var info TaskInfo
		var lease, attempt, resultID sql.NullString
		var brief []byte
		if err := rows.Scan(&info.ID, &info.WorkflowID, &info.ProjectID, &info.Status, &info.Generation, &info.DefinitionRevision, &info.WorkflowRevision, &info.Fence, &lease, &attempt, &resultID, &info.ResultVersion, &brief); err != nil {
			return nil, err
		}
		if json.Unmarshal(brief, &info.Brief) != nil {
			return nil, errors.New("stored task brief is invalid")
		}
		if lease.Valid {
			info.LeaseID = model.ID(lease.String)
		}
		if attempt.Valid {
			info.AttemptID = model.ID(attempt.String)
		}
		if resultID.Valid {
			info.ResultID = model.ID(resultID.String)
		}
		tasks = append(tasks, info)
	}
	return tasks, rows.Err()
}

func nullableID(value model.ID) any {
	if value == "" {
		return nil
	}
	return value
}

func (service *Service) ValidateAttempt(ctx context.Context, principal Principal, taskID, leaseID, attemptID model.ID, fence int64) error {
	if taskID == "" || leaseID == "" || attemptID == "" || fence < 1 {
		return ErrForbidden
	}
	var actualAttempt, agentID, credentialID model.ID
	var actualFence, taskFence int64
	var activeLease sql.NullString
	err := service.db.QueryRowContext(ctx, `SELECT l.attempt_id,l.agent_id,l.credential_id,l.fence,t.active_lease_id,t.fence
FROM tasks t JOIN workflows w USING(owner_id,workflow_id) JOIN leases l ON l.owner_id=t.owner_id AND l.task_id=t.task_id
	WHERE t.owner_id=$1 AND t.task_id=$2 AND l.lease_id=$3`, principal.OwnerID, taskID, leaseID).Scan(&actualAttempt, &agentID, &credentialID, &actualFence, &activeLease, &taskFence)
	if errors.Is(err, sql.ErrNoRows) {
		return ErrNotFound
	}
	if err != nil {
		return err
	}
	if actualAttempt != attemptID || actualFence != fence || taskFence != fence || agentID != principal.AgentID || credentialID != principal.CredentialID || !activeLease.Valid || activeLease.String != string(leaseID) {
		return ErrConflict
	}
	return nil
}

// ValidateSubmissionBinding permits a replay after the original submission
// closed its lease while still requiring the immutable lease identity to match.
func (service *Service) ValidateSubmissionBinding(ctx context.Context, principal Principal, taskID, leaseID, attemptID model.ID, fence int64) error {
	if taskID == "" || leaseID == "" || attemptID == "" || fence < 1 {
		return ErrForbidden
	}
	var actualTask, actualAttempt, agentID, credentialID model.ID
	var actualFence int64
	err := service.db.QueryRowContext(ctx, `SELECT l.task_id,l.attempt_id,l.agent_id,l.credential_id,l.fence
FROM leases l WHERE l.owner_id=$1 AND l.lease_id=$2`, principal.OwnerID, leaseID).Scan(&actualTask, &actualAttempt, &agentID, &credentialID, &actualFence)
	if errors.Is(err, sql.ErrNoRows) {
		return ErrNotFound
	}
	if err != nil {
		return err
	}
	if actualTask != taskID || actualAttempt != attemptID || actualFence != fence || agentID != principal.AgentID || credentialID != principal.CredentialID {
		return ErrConflict
	}
	return nil
}

func (service *Service) CreateTaskQuestion(ctx context.Context, principal Principal, request TaskActionRequest, kind string) (TaskQuestion, error) {
	question, _, err := service.createTaskQuestion(ctx, principal, request, kind)
	return question, err
}

func (service *Service) createTaskQuestion(ctx context.Context, principal Principal, request TaskActionRequest, kind string) (TaskQuestion, bool, error) {
	scope := "task.block"
	if kind == "clarify" {
		scope = "task.clarify"
	} else if kind == "failure" {
		scope = "task.fail"
	} else if kind != "block" {
		return TaskQuestion{}, false, ErrForbidden
	}
	if !principal.Allows(scope) || strings.TrimSpace(request.Message) == "" || len(request.Message) > 8000 {
		return TaskQuestion{}, false, ErrForbidden
	}
	digest, err := requestDigest(struct {
		TaskID    model.ID
		AttemptID model.ID
		Fence     int64
		Kind      string
		Message   string
	}{request.TaskID, request.AttemptID, request.Fence, kind, request.Message})
	if err != nil {
		return TaskQuestion{}, false, err
	}
	operation := "task." + kind
	if replay, found, err := replayIdempotent(ctx, service.db, principal.OwnerID, principal.AgentID, operation, request.IdempotencyKey, digest); err != nil {
		return TaskQuestion{}, false, err
	} else if found {
		var question TaskQuestion
		if err := json.Unmarshal(replay, &question); err != nil {
			return TaskQuestion{}, false, err
		}
		return question, false, nil
	}
	if err := service.ValidateAttempt(ctx, principal, request.TaskID, request.LeaseID, request.AttemptID, request.Fence); err != nil {
		return TaskQuestion{}, false, err
	}
	actor, err := service.actorForLease(ctx, principal, request.LeaseID)
	if err != nil {
		return TaskQuestion{}, false, err
	}
	id, err := model.NewID()
	if err != nil {
		return TaskQuestion{}, false, err
	}
	tx, err := service.db.BeginTx(ctx, nil)
	if err != nil {
		return TaskQuestion{}, false, err
	}
	defer func() { _ = tx.Rollback() }()
	replay, found, err := beginIdempotent(ctx, tx, principal.OwnerID, principal.AgentID, operation, request.IdempotencyKey, digest)
	if err != nil {
		return TaskQuestion{}, false, err
	}
	if found {
		var question TaskQuestion
		if err := json.Unmarshal(replay, &question); err != nil {
			return TaskQuestion{}, false, err
		}
		if err := tx.Commit(); err != nil {
			return TaskQuestion{}, false, err
		}
		return question, false, nil
	}
	var question TaskQuestion
	err = tx.QueryRowContext(ctx, `INSERT INTO task_questions(owner_id,question_id,workflow_id,task_id,attempt_id,fence,kind,body,status)
VALUES($1,$2,$3,$4,$5,$6,$7,$8,'open') RETURNING question_id,attempt_id,fence,kind,body,status,created_at`, principal.OwnerID, id, actor.WorkflowID, request.TaskID, request.AttemptID, request.Fence, kind, request.Message).Scan(&question.ID, &question.AttemptID, &question.Fence, &question.Kind, &question.Body, &question.Status, &question.CreatedAt)
	if err != nil {
		return TaskQuestion{}, false, err
	}
	if err := finishIdempotent(ctx, tx, principal.OwnerID, principal.AgentID, operation, request.IdempotencyKey, question); err != nil {
		return TaskQuestion{}, false, err
	}
	if err := tx.Commit(); err != nil {
		return TaskQuestion{}, false, err
	}
	return question, true, nil
}

func (service *Service) ReworkTask(ctx context.Context, principal Principal, request TaskActionRequest) error {
	if !principal.Allows("task.rework") || request.ExpectedRevision < 1 || request.ResultID == "" || strings.TrimSpace(request.Message) == "" || strings.TrimSpace(request.Acceptance) == "" {
		return ErrForbidden
	}
	var workflowID model.ID
	var projectID model.ID
	var revision, version int64
	var currentResult sql.NullString
	err := service.db.QueryRowContext(ctx, `SELECT t.workflow_id,w.project_id,w.graph_rev,t.current_result_id,r.version
FROM tasks t JOIN workflows w USING(owner_id,workflow_id) JOIN results r ON r.owner_id=t.owner_id AND r.result_id=t.current_result_id
WHERE t.owner_id=$1 AND t.task_id=$2`, principal.OwnerID, request.TaskID).Scan(&workflowID, &projectID, &revision, &currentResult, &version)
	if errors.Is(err, sql.ErrNoRows) {
		return ErrNotFound
	}
	if err != nil {
		return err
	}
	if revision != request.ExpectedRevision || !currentResult.Valid || currentResult.String != string(request.ResultID) {
		return ErrConflict
	}
	if request.WorkflowID != "" && request.WorkflowID != workflowID {
		return ErrForbidden
	}
	if request.InstanceID == "" || request.Generation < 1 {
		return ErrForbidden
	}
	actor, err := service.prepareActor(ctx, principal, request.TaskID, request.InstanceID, request.Generation)
	if err != nil {
		return err
	}
	if err := service.kernel.Rework(ctx, actor, request.ResultID, version, request.Message, request.Acceptance); err != nil {
		return err
	}
	return nil
}

func (service *Service) ReviewTask(ctx context.Context, principal Principal, request TaskActionRequest) (model.ID, error) {
	if !principal.Allows("task.review") || request.ExpectedRevision < 1 || request.ResultID == "" || request.Decision != "approve" && request.Decision != "reject" {
		return "", ErrForbidden
	}
	if request.Decision == "reject" {
		if err := service.ReworkTask(ctx, principal, request); err != nil {
			return "", err
		}
	}
	var currentResult sql.NullString
	var revision int64
	err := service.db.QueryRowContext(ctx, `SELECT t.current_result_id,w.graph_rev FROM tasks t JOIN workflows w USING(owner_id,workflow_id) WHERE t.owner_id=$1 AND t.task_id=$2`, principal.OwnerID, request.TaskID).Scan(&currentResult, &revision)
	if errors.Is(err, sql.ErrNoRows) {
		return "", ErrNotFound
	}
	if err != nil {
		return "", err
	}
	if revision != request.ExpectedRevision || request.Decision == "approve" && (!currentResult.Valid || currentResult.String != string(request.ResultID)) {
		return "", ErrConflict
	}
	reviewID, err := model.NewID()
	if err != nil {
		return "", err
	}
	_, err = service.db.ExecContext(ctx, `INSERT INTO task_reviews(owner_id,review_id,task_id,result_id,reviewer_agent_id,expected_revision,decision,reason,acceptance)
VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9)`, principal.OwnerID, reviewID, request.TaskID, request.ResultID, principal.AgentID, request.ExpectedRevision, request.Decision, request.Message, request.Acceptance)
	return reviewID, err
}

// FailTask records a bound failure report. The daemon supervisor must confirm
// physical process exit before applying the kernel's retry/final-failure path.
func (service *Service) FailTask(ctx context.Context, principal Principal, request TaskActionRequest) (TaskQuestion, error) {
	if !principal.Allows("task.fail") || strings.TrimSpace(request.Message) == "" || len(request.Message) > 8000 {
		return TaskQuestion{}, ErrForbidden
	}
	return service.CreateTaskQuestion(ctx, principal, request, "failure")
}

func (service *Service) PollEvents(ctx context.Context, principal Principal, projectID model.ID, cursor int64, limit int) (EventPage, error) {
	if !principal.Allows("events.read") || cursor < 0 || limit < 1 || limit > 100 {
		return EventPage{}, ErrForbidden
	}
	grant, err := service.projectGrant(ctx, principal, projectID)
	if errors.Is(err, sql.ErrNoRows) || err == nil && grant.Status != "active" {
		return EventPage{}, ErrForbidden
	}
	if err != nil {
		return EventPage{}, err
	}
	rows, err := service.db.QueryContext(ctx, `SELECT e.event_id,e.sequence,e.workflow_id,e.task_id,e.event_type,e.object_revision,e.payload,e.occurred_at
FROM events e LEFT JOIN workflows w ON w.owner_id=e.owner_id AND w.workflow_id=e.workflow_id
WHERE e.owner_id=$1 AND e.recovery_epoch=$2 AND e.stream_id='root' AND e.sequence>$3
AND w.project_id=$4 ORDER BY e.sequence LIMIT $5`, principal.OwnerID, service.epoch, cursor, projectID, limit+1)
	if err != nil {
		return EventPage{}, err
	}
	defer func() { _ = rows.Close() }()
	page := EventPage{NextCursor: cursor}
	for rows.Next() {
		var item EventRecord
		var workflow, task sql.NullString
		if err := rows.Scan(&item.ID, &item.Cursor, &workflow, &task, &item.Type, &item.Revision, &item.Payload, &item.At); err != nil {
			return EventPage{}, err
		}
		if workflow.Valid {
			item.Workflow = model.ID(workflow.String)
		}
		if task.Valid {
			item.Task = model.ID(task.String)
		}
		if len(page.Events) == limit {
			page.HasMore = true
			break
		}
		page.Events = append(page.Events, item)
		page.NextCursor = item.Cursor
	}
	return page, rows.Err()
}

func (service *Service) ReadArtifactChunk(ctx context.Context, principal Principal, artifactID, taskID, projectID model.ID, offset int64, length int) ([]byte, ArtifactReference, bool, error) {
	if !principal.Allows("artifact.read") || offset < 0 || length < 1 || length > 1<<20 {
		return nil, ArtifactReference{}, false, ErrForbidden
	}
	grant, err := service.projectGrant(ctx, principal, projectID)
	if errors.Is(err, sql.ErrNoRows) || err == nil && grant.Status != "active" {
		return nil, ArtifactReference{}, false, ErrForbidden
	}
	if err != nil {
		return nil, ArtifactReference{}, false, err
	}
	var ref ArtifactReference
	err = service.db.QueryRowContext(ctx, `SELECT a.artifact_id,l.role,a.sha256,a.size_bytes,a.kind
FROM artifacts a JOIN artifact_links l ON l.owner_id=a.owner_id AND l.artifact_id=a.artifact_id
JOIN results r ON r.owner_id=l.owner_id AND r.result_id=l.subject_id AND l.subject_type='result'
JOIN tasks t ON t.owner_id=r.owner_id AND t.task_id=r.task_id
JOIN workflows w ON w.owner_id=t.owner_id AND w.workflow_id=t.workflow_id
WHERE a.owner_id=$1 AND a.artifact_id=$2 AND t.task_id=$3 AND w.project_id=$4 AND a.status='verified'`, principal.OwnerID, artifactID, taskID, projectID).Scan(&ref.ID, &ref.Role, &ref.Digest, &ref.Size, &ref.MediaType)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, ArtifactReference{}, false, ErrNotFound
	}
	if err != nil {
		return nil, ArtifactReference{}, false, err
	}
	if offset > ref.Size {
		return nil, ArtifactReference{}, false, ErrForbidden
	}
	reader, object, err := service.blobs.Open(ctx, ref.Digest)
	if err != nil {
		return nil, ArtifactReference{}, false, err
	}
	defer func() { _ = reader.Close() }()
	if object.Size != ref.Size || object.Digest != ref.Digest {
		return nil, ArtifactReference{}, false, errors.New("artifact metadata does not match Blob")
	}
	if _, err := io.CopyN(io.Discard, reader, offset); err != nil && !errors.Is(err, io.EOF) {
		return nil, ArtifactReference{}, false, err
	}
	chunk := make([]byte, length)
	n, err := io.ReadFull(reader, chunk)
	if err != nil && !errors.Is(err, io.EOF) && !errors.Is(err, io.ErrUnexpectedEOF) {
		return nil, ArtifactReference{}, false, err
	}
	chunk = chunk[:n]
	return chunk, ref, offset+int64(n) >= ref.Size, nil
}

type ArtifactWriteChunkRequest struct {
	UploadID       model.ID
	Offset         int64
	Data           []byte
	ExpectedSize   int64
	ExpectedSHA256 string
	MediaType      string
	Final          bool
}

type ArtifactWriteChunkResult struct {
	UploadID   model.ID           `json:"upload_id"`
	NextOffset int64              `json:"next_offset"`
	Complete   bool               `json:"complete"`
	Artifact   *ArtifactReference `json:"artifact,omitempty"`
}

func (service *Service) WriteArtifactChunk(ctx context.Context, principal Principal, request ArtifactWriteChunkRequest) (ArtifactWriteChunkResult, error) {
	if !principal.Allows("artifact.write") || request.Offset < 0 || len(request.Data) == 0 || len(request.Data) > 1<<20 || request.ExpectedSize < 0 || request.ExpectedSize > ArtifactLimit || request.Offset+int64(len(request.Data)) > request.ExpectedSize || !validDigest(request.ExpectedSHA256) || strings.TrimSpace(request.MediaType) == "" || len(request.MediaType) > 200 {
		return ArtifactWriteChunkResult{}, ErrForbidden
	}
	if _, err := model.ParseID(string(request.UploadID)); err != nil {
		return ArtifactWriteChunkResult{}, ErrForbidden
	}
	tx, err := service.db.BeginTx(ctx, nil)
	if err != nil {
		return ArtifactWriteChunkResult{}, err
	}
	defer func() { _ = tx.Rollback() }()
	var storedData, mediaType, digest, status string
	var expectedSize int64
	var artifactID sql.NullString
	created := false
	err = tx.QueryRowContext(ctx, `SELECT data,media_type,expected_sha256,expected_size,status,artifact_id FROM artifact_upload_sessions
WHERE owner_id=$1 AND upload_id=$2 FOR UPDATE`, principal.OwnerID, request.UploadID).Scan(&storedData, &mediaType, &digest, &expectedSize, &status, &artifactID)
	if errors.Is(err, sql.ErrNoRows) {
		if request.Offset != 0 {
			return ArtifactWriteChunkResult{}, ErrConflict
		}
		if _, err := tx.ExecContext(ctx, `INSERT INTO artifact_upload_sessions(owner_id,agent_id,upload_id,media_type,expected_size,expected_sha256,data,status)
VALUES($1,$2,$3,$4,$5,$6,'','open')`, principal.OwnerID, principal.AgentID, request.UploadID, request.MediaType, request.ExpectedSize, request.ExpectedSHA256); err != nil {
			return ArtifactWriteChunkResult{}, err
		}
		storedData, mediaType, digest, expectedSize, status, created = "", request.MediaType, request.ExpectedSHA256, request.ExpectedSize, "open", true
	} else if err != nil {
		return ArtifactWriteChunkResult{}, err
	} else if mediaType != request.MediaType || digest != request.ExpectedSHA256 || expectedSize != request.ExpectedSize {
		return ArtifactWriteChunkResult{}, ErrConflict
	}
	if status == "complete" && artifactID.Valid {
		var ref ArtifactReference
		if err := tx.QueryRowContext(ctx, `SELECT artifact_id,sha256,size_bytes,kind FROM artifacts WHERE owner_id=$1 AND artifact_id=$2`, principal.OwnerID, artifactID.String).Scan(&ref.ID, &ref.Digest, &ref.Size, &ref.MediaType); err != nil {
			return ArtifactWriteChunkResult{}, err
		}
		result := ArtifactWriteChunkResult{UploadID: request.UploadID, NextOffset: ref.Size, Complete: true, Artifact: &ref}
		if err := tx.Commit(); err != nil {
			return ArtifactWriteChunkResult{}, err
		}
		return result, nil
	}
	current, err := hex.DecodeString(storedData)
	if err != nil {
		return ArtifactWriteChunkResult{}, errors.New("stored artifact upload data is invalid")
	}
	if !created && request.Offset < int64(len(current)) {
		end := request.Offset + int64(len(request.Data))
		if end > int64(len(current)) || !bytes.Equal(current[request.Offset:end], request.Data) {
			return ArtifactWriteChunkResult{}, ErrConflict
		}
		if err := tx.Commit(); err != nil {
			return ArtifactWriteChunkResult{}, err
		}
		return ArtifactWriteChunkResult{UploadID: request.UploadID, NextOffset: int64(len(current)), Complete: false}, nil
	}
	if request.Offset != int64(len(current)) {
		return ArtifactWriteChunkResult{}, ErrConflict
	}
	current = append(current, request.Data...)
	if int64(len(current)) > expectedSize {
		return ArtifactWriteChunkResult{}, ErrForbidden
	}
	storedData = hex.EncodeToString(current)
	if !request.Final {
		if int64(len(current)) == expectedSize {
			return ArtifactWriteChunkResult{}, ErrConflict
		}
		if _, err := tx.ExecContext(ctx, `UPDATE artifact_upload_sessions SET data=$3,updated_at=clock_timestamp() WHERE owner_id=$1 AND upload_id=$2 AND status='open'`, principal.OwnerID, request.UploadID, storedData); err != nil {
			return ArtifactWriteChunkResult{}, err
		}
		if err := tx.Commit(); err != nil {
			return ArtifactWriteChunkResult{}, err
		}
		return ArtifactWriteChunkResult{UploadID: request.UploadID, NextOffset: int64(len(current))}, nil
	}
	if int64(len(current)) != expectedSize {
		return ArtifactWriteChunkResult{}, ErrConflict
	}
	actual := sha256.Sum256(current)
	if hex.EncodeToString(actual[:]) != digest {
		return ArtifactWriteChunkResult{}, ErrForbidden
	}
	object, err := service.blobs.Put(ctx, bytes.NewReader(current), mediaType, ArtifactLimit)
	if err != nil {
		return ArtifactWriteChunkResult{}, err
	}
	artifact, err := model.NewID()
	if err != nil {
		return ArtifactWriteChunkResult{}, err
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO artifacts(owner_id,artifact_id,kind,object_uri,immutable_version,sha256,size_bytes,status)
VALUES($1,$2,$3,$4,$5,$6,$7,'verified')`, principal.OwnerID, artifact, mediaType, "sha256/"+object.Digest, object.Digest, object.Digest, object.Size); err != nil {
		return ArtifactWriteChunkResult{}, err
	}
	if _, err := tx.ExecContext(ctx, `UPDATE artifact_upload_sessions SET data=$3,status='complete',artifact_id=$4,updated_at=clock_timestamp() WHERE owner_id=$1 AND upload_id=$2`, principal.OwnerID, request.UploadID, storedData, artifact); err != nil {
		return ArtifactWriteChunkResult{}, err
	}
	ref := ArtifactReference{ID: artifact, Digest: object.Digest, Size: object.Size, MediaType: mediaType}
	if err := tx.Commit(); err != nil {
		return ArtifactWriteChunkResult{}, err
	}
	return ArtifactWriteChunkResult{UploadID: request.UploadID, NextOffset: object.Size, Complete: true, Artifact: &ref}, nil
}
