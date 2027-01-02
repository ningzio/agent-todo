package hub

import (
	"context"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"
	"time"

	"github.com/ningzio/agent-todo/loom/internal/platform/postgres"
	"github.com/ningzio/agent-todo/loom/internal/result"
	"github.com/ningzio/agent-todo/loom/model"
)

type ClaimRequest struct {
	WorkflowID model.ID `json:"workflow_id"`
	TaskID     model.ID `json:"task_id"`
	InstanceID model.ID `json:"instance_id"`
	Generation int64    `json:"instance_generation"`
}

type ClaimedTask struct {
	WorkflowID model.ID  `json:"workflow_id"`
	ProjectID  model.ID  `json:"project_id"`
	TaskID     model.ID  `json:"task_id"`
	Generation int64     `json:"generation"`
	Definition int64     `json:"definition_revision"`
	LeaseID    model.ID  `json:"lease_id"`
	AttemptID  model.ID  `json:"attempt_id"`
	Fence      int64     `json:"fence"`
	ExpiresAt  time.Time `json:"expires_at"`
	Brief      TaskBrief `json:"brief"`
	LockTrace  []string  `json:"-"`
}

type LeaseRequest struct {
	LeaseID        model.ID `json:"lease_id"`
	IdempotencyKey string   `json:"idempotency_key"`
	Sequence       int64    `json:"sequence,omitempty"`
	TTLSeconds     int64    `json:"ttl_seconds,omitempty"`
}

type ArtifactUpload struct {
	ID     model.ID          `json:"artifact_id"`
	Object result.BlobObject `json:"object"`
}

type ArtifactReference struct {
	ID        model.ID `json:"artifact_id"`
	Role      string   `json:"role"`
	Digest    string   `json:"sha256"`
	Size      int64    `json:"size_bytes"`
	MediaType string   `json:"media_type"`
}

type SubmitRequest struct {
	LeaseID        model.ID            `json:"lease_id"`
	ResultID       model.ID            `json:"result_id"`
	IdempotencyKey string              `json:"idempotency_key"`
	ExitCode       int                 `json:"exit_code"`
	Artifacts      []ArtifactReference `json:"artifacts,omitempty"`
	Message        string              `json:"message,omitempty"`
}

type ResultRecord struct {
	ID        model.ID            `json:"result_id"`
	TaskID    model.ID            `json:"task_id"`
	Version   int64               `json:"version"`
	Status    string              `json:"status"`
	Cause     string              `json:"cause"`
	Payload   json.RawMessage     `json:"payload"`
	Artifacts []ArtifactReference `json:"artifacts,omitempty"`
}

func (service *Service) Claim(ctx context.Context, principal Principal, request ClaimRequest) (ClaimedTask, error) {
	if !principal.Allows("task.claim") {
		return ClaimedTask{}, ErrForbidden
	}
	actor, err := service.prepareActor(ctx, principal, request.TaskID, request.InstanceID, request.Generation)
	if err != nil {
		return ClaimedTask{}, err
	}
	var projectID model.ID
	var taskGeneration, definition int64
	var briefRaw, capabilityRaw []byte
	err = service.db.QueryRowContext(ctx, `SELECT w.project_id,t.generation,t.definition_rev,d.brief,c.capabilities
FROM tasks t JOIN workflows w USING(owner_id,workflow_id) JOIN task_defs d USING(owner_id,task_id,definition_rev)
JOIN agents a ON a.owner_id=t.owner_id AND a.agent_id=$3 AND a.status='active'
JOIN agent_cards c ON c.owner_id=a.owner_id AND c.agent_id=a.agent_id AND c.card_version=a.current_card_version
WHERE t.owner_id=$1 AND t.task_id=$2 AND t.workflow_id=$4 AND t.status='ready' AND t.active_lease_id IS NULL`, principal.OwnerID, request.TaskID, principal.AgentID, request.WorkflowID).Scan(&projectID, &taskGeneration, &definition, &briefRaw, &capabilityRaw)
	if errors.Is(err, sql.ErrNoRows) {
		return ClaimedTask{}, ErrNotFound
	}
	if err != nil {
		return ClaimedTask{}, err
	}
	brief, err := decodeBrief(briefRaw)
	if err != nil {
		return ClaimedTask{}, err
	}
	var capabilities map[string]bool
	if json.Unmarshal(capabilityRaw, &capabilities) != nil || !capabilitiesMatch(brief.RequiredCapabilities, capabilities) {
		return ClaimedTask{}, ErrForbidden
	}
	dispatchID, err := model.NewID()
	if err != nil {
		return ClaimedTask{}, err
	}
	leaseID, err := model.NewID()
	if err != nil {
		return ClaimedTask{}, err
	}
	attemptID, err := model.NewID()
	if err != nil {
		return ClaimedTask{}, err
	}
	launchID, err := model.NewID()
	if err != nil {
		return ClaimedTask{}, err
	}
	claimed, err := service.kernel.ClaimNext(ctx, postgres.ClaimRequest{
		Actor: actor, DispatchID: dispatchID, LeaseID: leaseID, AttemptID: attemptID, LaunchID: launchID,
		SlotID: fmt.Sprintf("%s/0", request.InstanceID), IdempotencyKey: "claim/" + string(launchID), LeaseTTL: defaultLeaseDuration,
	})
	if err != nil {
		return ClaimedTask{}, err
	}
	if claimed.LeaseID == "" {
		return ClaimedTask{}, ErrConflict
	}
	return ClaimedTask{
		WorkflowID: request.WorkflowID, ProjectID: projectID, TaskID: request.TaskID, Generation: taskGeneration,
		Definition: definition, LeaseID: claimed.LeaseID, AttemptID: claimed.AttemptID, Fence: claimed.Fence,
		ExpiresAt: time.Now().UTC().Add(defaultLeaseDuration), Brief: brief, LockTrace: claimed.LockTrace,
	}, nil
}

func (service *Service) Start(ctx context.Context, principal Principal, request LeaseRequest) (postgres.LeaseCommandResult, error) {
	actor, err := service.actorForLease(ctx, principal, request.LeaseID)
	if err != nil {
		return postgres.LeaseCommandResult{}, err
	}
	return service.kernel.StartAttempt(ctx, actor, request.LeaseID, request.IdempotencyKey)
}

func (service *Service) Progress(ctx context.Context, principal Principal, request LeaseRequest) (postgres.LeaseCommandResult, error) {
	actor, err := service.actorForLease(ctx, principal, request.LeaseID)
	if err != nil {
		return postgres.LeaseCommandResult{}, err
	}
	return service.kernel.ReportProgress(ctx, actor, request.LeaseID, request.IdempotencyKey, request.Sequence)
}

func (service *Service) Renew(ctx context.Context, principal Principal, request LeaseRequest) (postgres.LeaseCommandResult, error) {
	actor, err := service.actorForLease(ctx, principal, request.LeaseID)
	if err != nil {
		return postgres.LeaseCommandResult{}, err
	}
	if request.TTLSeconds < 1 || request.TTLSeconds > 300 {
		return postgres.LeaseCommandResult{}, ErrForbidden
	}
	return service.kernel.RenewLease(ctx, actor, request.LeaseID, request.IdempotencyKey, time.Duration(request.TTLSeconds)*time.Second)
}

func (service *Service) Submit(ctx context.Context, principal Principal, request SubmitRequest) (model.ID, error) {
	if !principal.Allows("task.submit") || request.ExitCode != 0 {
		return "", ErrForbidden
	}
	actor, err := service.actorForLease(ctx, principal, request.LeaseID)
	if err != nil {
		return "", err
	}
	for _, artifact := range request.Artifacts {
		if artifact.Role == "" || strings.TrimSpace(artifact.Role) != artifact.Role || !validDigest(artifact.Digest) {
			return "", ErrForbidden
		}
		var digest, status string
		var size int64
		if err := service.db.QueryRowContext(ctx, `SELECT sha256,size_bytes,status FROM artifacts WHERE owner_id=$1 AND artifact_id=$2`, principal.OwnerID, artifact.ID).Scan(&digest, &size, &status); err != nil {
			return "", err
		}
		if digest != artifact.Digest || size != artifact.Size || status != "verified" {
			return "", ErrForbidden
		}
	}
	payload, err := json.Marshal(map[string]any{"exit_code": request.ExitCode, "message": request.Message, "artifacts": request.Artifacts})
	if err != nil {
		return "", err
	}
	resultID, err := service.kernel.SubmitResult(ctx, actor, request.LeaseID, request.ResultID, request.IdempotencyKey, payload)
	if err != nil {
		return "", err
	}
	tx, err := service.db.BeginTx(ctx, nil)
	if err != nil {
		return "", err
	}
	defer func() { _ = tx.Rollback() }()
	for _, artifact := range request.Artifacts {
		if _, err := tx.ExecContext(ctx, `INSERT INTO artifact_links(owner_id,subject_type,subject_id,artifact_id,role)
VALUES($1,'result',$2,$3,$4) ON CONFLICT(owner_id,subject_type,subject_id,artifact_id) DO NOTHING`, principal.OwnerID, resultID, artifact.ID, artifact.Role); err != nil {
			return "", err
		}
	}
	if err := tx.Commit(); err != nil {
		return "", err
	}
	return resultID, nil
}

func (service *Service) UploadArtifact(ctx context.Context, principal Principal, source io.Reader, mediaType string, maxBytes int64) (ArtifactUpload, error) {
	if !principal.Allows("artifact.write") || maxBytes < 0 || maxBytes > ArtifactLimit {
		return ArtifactUpload{}, ErrForbidden
	}
	object, err := service.blobs.Put(ctx, source, mediaType, maxBytes)
	if err != nil {
		return ArtifactUpload{}, err
	}
	artifactID, err := model.NewID()
	if err != nil {
		return ArtifactUpload{}, err
	}
	if _, err := service.db.ExecContext(ctx, `INSERT INTO artifacts(owner_id,artifact_id,kind,object_uri,immutable_version,sha256,size_bytes,status)
VALUES($1,$2,$3,$4,$5,$6,$7,'verified')`, principal.OwnerID, artifactID, mediaType, "sha256/"+object.Digest, object.Digest, object.Digest, object.Size); err != nil {
		return ArtifactUpload{}, err
	}
	return ArtifactUpload{ID: artifactID, Object: object}, nil
}

func (service *Service) ReadArtifact(ctx context.Context, principal Principal, artifactID model.ID) (io.ReadCloser, ArtifactReference, error) {
	if !principal.Allows("artifact.read") {
		return nil, ArtifactReference{}, ErrForbidden
	}
	var reference ArtifactReference
	err := service.db.QueryRowContext(ctx, `SELECT a.artifact_id,l.role,a.sha256,a.size_bytes,a.kind
FROM artifacts a JOIN artifact_links l ON l.owner_id=a.owner_id AND l.artifact_id=a.artifact_id
WHERE a.owner_id=$1 AND a.artifact_id=$2 AND a.status='verified' AND l.subject_type='result'`, principal.OwnerID, artifactID).Scan(&reference.ID, &reference.Role, &reference.Digest, &reference.Size, &reference.MediaType)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, ArtifactReference{}, ErrNotFound
	}
	if err != nil {
		return nil, ArtifactReference{}, err
	}
	reader, object, err := service.blobs.Open(ctx, reference.Digest)
	if err != nil {
		return nil, ArtifactReference{}, err
	}
	if object.Size != reference.Size || object.Digest != reference.Digest {
		_ = reader.Close()
		return nil, ArtifactReference{}, errors.New("artifact metadata does not match Blob")
	}
	return reader, reference, nil
}

func (service *Service) GetResult(ctx context.Context, principal Principal, resultID model.ID) (ResultRecord, error) {
	if !principal.Allows("workflow.read") && !principal.Allows("result.read") && !principal.Allows("artifact.read") {
		return ResultRecord{}, ErrForbidden
	}
	var record ResultRecord
	err := service.db.QueryRowContext(ctx, `SELECT result_id,task_id,version,status,cause,payload FROM results WHERE owner_id=$1 AND result_id=$2`, principal.OwnerID, resultID).Scan(&record.ID, &record.TaskID, &record.Version, &record.Status, &record.Cause, &record.Payload)
	if errors.Is(err, sql.ErrNoRows) {
		return ResultRecord{}, ErrNotFound
	}
	if err != nil {
		return ResultRecord{}, err
	}
	var projectID model.ID
	if err := service.db.QueryRowContext(ctx, `SELECT w.project_id FROM results r JOIN tasks t USING(owner_id,task_id) JOIN workflows w USING(owner_id,workflow_id)
WHERE r.owner_id=$1 AND r.result_id=$2`, principal.OwnerID, resultID).Scan(&projectID); err != nil {
		return ResultRecord{}, err
	}
	grant, err := service.projectGrant(ctx, principal, projectID)
	if errors.Is(err, sql.ErrNoRows) || err == nil && grant.Status != "active" {
		return ResultRecord{}, ErrNotFound
	}
	if err != nil {
		return ResultRecord{}, err
	}
	rows, err := service.db.QueryContext(ctx, `SELECT a.artifact_id,l.role,a.sha256,a.size_bytes,a.kind FROM artifacts a
JOIN artifact_links l ON l.owner_id=a.owner_id AND l.artifact_id=a.artifact_id
WHERE a.owner_id=$1 AND l.subject_type='result' AND l.subject_id=$2 AND a.status='verified' ORDER BY a.artifact_id`, principal.OwnerID, resultID)
	if err != nil {
		return ResultRecord{}, err
	}
	defer func() { _ = rows.Close() }()
	for rows.Next() {
		var artifact ArtifactReference
		if err := rows.Scan(&artifact.ID, &artifact.Role, &artifact.Digest, &artifact.Size, &artifact.MediaType); err != nil {
			return ResultRecord{}, err
		}
		record.Artifacts = append(record.Artifacts, artifact)
	}
	if err := rows.Err(); err != nil {
		return ResultRecord{}, err
	}
	return record, nil
}

func (service *Service) Subscribe(ctx context.Context, principal Principal, projectID, instanceID model.ID, operation string, expected postgres.Subscription) (postgres.Subscription, error) {
	if !principal.Allows("subscription.manage") {
		return postgres.Subscription{}, ErrForbidden
	}
	var grant postgres.GrantState
	var err error
	if operation == "current" {
		// Recovery is a lookup. Never provision a grant or mutate a binding.
		if _, err = model.ParseID(string(projectID)); err != nil {
			return postgres.Subscription{}, ErrForbidden
		}
		grant, err = service.projectGrant(ctx, principal, projectID)
		if errors.Is(err, sql.ErrNoRows) || err == nil && grant.Status != "active" {
			return postgres.Subscription{}, ErrForbidden
		}
		operation = "" // Bind's existing query operation.
	} else {
		grant, err = service.ensureProjectGrant(ctx, principal, projectID)
	}
	if err != nil {
		return postgres.Subscription{}, err
	}
	var credentialVersion int64
	if err := service.db.QueryRowContext(ctx, `SELECT version FROM credential_ceilings WHERE owner_id=$1 AND credential_id=$2 AND status='active'`, principal.OwnerID, principal.CredentialID).Scan(&credentialVersion); errors.Is(err, sql.ErrNoRows) {
		return postgres.Subscription{}, ErrUnauthorized
	} else if err != nil {
		return postgres.Subscription{}, err
	}
	if expected.Target == "" {
		expected.Target = string(instanceID)
	}
	actor := postgres.ProjectSubscriptionActor{
		OwnerID: principal.OwnerID, ProjectID: projectID, AgentID: principal.AgentID,
		CredentialID: principal.CredentialID, GrantID: grant.GrantID, CredentialVersion: credentialVersion,
		GrantVersion: grant.Version, RecoveryEpoch: service.epoch, Destination: string(instanceID), Filter: "dispatch.offered", OuterScopes: principal.Scopes,
	}
	binding, err := service.kernel.Bind(ctx, actor, operation, expected, instanceTTL)
	if errors.Is(err, sql.ErrNoRows) {
		return postgres.Subscription{}, ErrNotFound
	}
	if code, ok := postgres.ErrorCode(err); ok {
		switch code {
		case model.ErrorConflict:
			return postgres.Subscription{}, ErrConflict
		case model.ErrorPermissionDenied:
			return postgres.Subscription{}, ErrForbidden
		}
	}
	return binding, err
}

func (service *Service) Snapshot(ctx context.Context, principal Principal, taskID, instanceID model.ID, generation, sequence int64) (postgres.Page, error) {
	if !principal.Allows("assignment.read") {
		return postgres.Page{}, ErrForbidden
	}
	actor, err := service.prepareActor(ctx, principal, taskID, instanceID, generation)
	if err != nil {
		return postgres.Page{}, err
	}
	return service.kernel.Snapshot(ctx, actor, postgres.Position{Owner: principal.OwnerID, Task: taskID, Epoch: service.epoch, Fence: service.taskFence(ctx, principal.OwnerID, taskID), Sequence: sequence}, 64)
}

func (service *Service) Wakeups(ctx context.Context, principal Principal, projectID, instanceID model.ID) ([]Workflow, error) {
	if !principal.Allows("subscription.manage") {
		return nil, ErrForbidden
	}
	var current bool
	if err := service.db.QueryRowContext(ctx, `SELECT EXISTS(
 SELECT 1 FROM subscriptions s
 JOIN subscription_bindings b ON b.owner_id=s.owner_id AND b.binding_key=s.binding_key AND b.current_subscription_id=s.subscription_id AND b.revision=s.revision
 JOIN credential_ceilings c ON c.owner_id=s.owner_id AND c.credential_id=$5
 WHERE s.owner_id=$1 AND s.agent_id=$3 AND s.target_ref=$4 AND s.status='active' AND s.expires_at>clock_timestamp()
 AND s.filters->'authorization_binding'->>'project_id'=$2::text
 AND c.status='active' AND s.filters->'authorization_binding'->>'credential_id'=$5::text
 AND s.filters->'authorization_binding'->>'credential_version'=c.version::text)`, principal.OwnerID, projectID, principal.AgentID, instanceID, principal.CredentialID).Scan(&current); err != nil {
		return nil, err
	}
	if !current {
		return nil, ErrUnauthorized
	}
	if err := service.reapExpiredLeases(ctx, principal, projectID); err != nil {
		return nil, err
	}
	var capabilityRaw []byte
	if err := service.db.QueryRowContext(ctx, `SELECT c.capabilities FROM agents a JOIN agent_cards c ON c.owner_id=a.owner_id AND c.agent_id=a.agent_id AND c.card_version=a.current_card_version
WHERE a.owner_id=$1 AND a.agent_id=$2 AND a.status='active'`, principal.OwnerID, principal.AgentID).Scan(&capabilityRaw); err != nil {
		return nil, err
	}
	var capabilities map[string]bool
	if json.Unmarshal(capabilityRaw, &capabilities) != nil {
		return nil, ErrForbidden
	}
	rows, err := service.db.QueryContext(ctx, `SELECT w.workflow_id,w.owner_id,w.project_id,w.status,w.graph_rev,w.final_task_id,t.status,coalesce(t.current_result_id::text,'')
FROM workflows w JOIN tasks t ON t.owner_id=w.owner_id AND t.workflow_id=w.workflow_id AND t.task_id=w.final_task_id
JOIN task_defs d ON d.owner_id=t.owner_id AND d.task_id=t.task_id AND d.definition_rev=t.definition_rev
WHERE w.owner_id=$1 AND w.project_id=$2 AND w.status IN ('open','running') AND t.status='ready' AND t.active_lease_id IS NULL AND t.current_dispatch_id IS NULL ORDER BY w.created_at,w.workflow_id`, principal.OwnerID, projectID)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var output []Workflow
	for rows.Next() {
		var workflow Workflow
		var raw []byte
		if err := rows.Scan(&workflow.ID, &workflow.OwnerID, &workflow.ProjectID, &workflow.Status, &workflow.GraphRev, &workflow.FinalTaskID, &workflow.TaskStatus, &workflow.ResultID); err != nil {
			return nil, err
		}
		if err := service.db.QueryRowContext(ctx, `SELECT brief FROM task_defs WHERE owner_id=$1 AND task_id=$2 AND definition_rev=(SELECT definition_rev FROM tasks WHERE owner_id=$1 AND task_id=$2)`, principal.OwnerID, workflow.FinalTaskID).Scan(&raw); err != nil {
			return nil, err
		}
		brief, err := decodeBrief(raw)
		if err != nil {
			return nil, err
		}
		if capabilitiesMatch(brief.RequiredCapabilities, capabilities) {
			output = append(output, workflow)
		}
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return output, nil
}

// reapExpiredLeases advances only leases whose database deadline has passed.
// The kernel expiry operation quarantines their physical slots, so taking over
// a Task never treats lease expiry as proof that an old process stopped.
func (service *Service) reapExpiredLeases(ctx context.Context, principal Principal, projectID model.ID) error {
	if !principal.Allows("task.cancel") {
		return nil
	}
	rows, err := service.db.QueryContext(ctx, `SELECT l.lease_id FROM leases l
JOIN tasks t ON t.owner_id=l.owner_id AND t.active_lease_id=l.lease_id
JOIN workflows w ON w.owner_id=t.owner_id AND w.workflow_id=t.workflow_id
WHERE l.owner_id=$1 AND w.project_id=$2 AND l.expires_at<=clock_timestamp()
ORDER BY l.expires_at,l.lease_id`, principal.OwnerID, projectID)
	if err != nil {
		return err
	}
	defer func() { _ = rows.Close() }()
	var expired []model.ID
	for rows.Next() {
		var leaseID model.ID
		if err := rows.Scan(&leaseID); err != nil {
			return err
		}
		expired = append(expired, leaseID)
	}
	if err := rows.Err(); err != nil {
		return err
	}
	for _, leaseID := range expired {
		actor, err := service.actorForLease(ctx, principal, leaseID)
		if errors.Is(err, ErrNotFound) || errors.Is(err, ErrForbidden) {
			continue
		}
		if err != nil {
			return err
		}
		if err := service.kernel.Interrupt(ctx, actor, leaseID, false); err != nil {
			var activeLease string
			readErr := service.db.QueryRowContext(ctx, `SELECT coalesce(active_lease_id::text,'') FROM tasks WHERE owner_id=$1 AND task_id=$2`, principal.OwnerID, actor.TaskID).Scan(&activeLease)
			if errors.Is(readErr, sql.ErrNoRows) || readErr == nil && activeLease != string(leaseID) {
				continue
			}
			if readErr != nil {
				return readErr
			}
			return err
		}
	}
	return nil
}

func (service *Service) prepareActor(ctx context.Context, principal Principal, taskID, instanceID model.ID, generation int64) (postgres.A3A4Actor, error) {
	if _, err := model.ParseID(string(taskID)); err != nil || generation <= 0 {
		return postgres.A3A4Actor{}, ErrForbidden
	}
	var projectID, workflowID model.ID
	if err := service.db.QueryRowContext(ctx, `SELECT project_id,workflow_id FROM workflows JOIN tasks USING(owner_id,workflow_id)
WHERE workflows.owner_id=$1 AND task_id=$2`, principal.OwnerID, taskID).Scan(&projectID, &workflowID); errors.Is(err, sql.ErrNoRows) {
		return postgres.A3A4Actor{}, ErrNotFound
	} else if err != nil {
		return postgres.A3A4Actor{}, err
	}
	if err := service.ensureSession(ctx, principal, taskID, instanceID, generation); err != nil {
		return postgres.A3A4Actor{}, err
	}
	return service.loadActor(ctx, principal, projectID, workflowID, taskID, instanceID, generation)
}

func (service *Service) ensureSession(ctx context.Context, principal Principal, taskID, instanceID model.ID, generation int64) error {
	var current int64
	var agentID, currentInstance model.ID
	var currentGeneration int64
	err := service.db.QueryRowContext(ctx, `SELECT version,agent_id,instance_id,instance_generation FROM task_session_permissions WHERE owner_id=$1 AND task_id=$2 AND session_key=$3`, principal.OwnerID, taskID, sessionKey(instanceID)).Scan(&current, &agentID, &currentInstance, &currentGeneration)
	if errors.Is(err, sql.ErrNoRows) {
		current = 0
	} else if err != nil {
		return err
	} else if agentID == principal.AgentID && currentInstance == instanceID && currentGeneration == generation {
		return nil
	}
	_, _, err = service.kernel.SetTaskSessionPermissions(ctx, postgres.SessionPermissionSpec{
		OwnerID: principal.OwnerID, TaskID: taskID, SessionKey: sessionKey(instanceID), AgentID: principal.AgentID,
		InstanceID: instanceID, InstanceGeneration: generation, Scopes: kernelScopes,
		Status: "active", ExpectedVersion: current, ActorID: principal.OwnerID, RecoveryEpoch: service.epoch,
	})
	return err
}

func (service *Service) loadActor(ctx context.Context, principal Principal, projectID, workflowID, taskID, instanceID model.ID, generation int64) (postgres.A3A4Actor, error) {
	actor := postgres.A3A4Actor{
		OwnerID: principal.OwnerID, ProjectID: projectID, WorkflowID: workflowID, TaskID: taskID,
		AgentID: principal.AgentID, CredentialID: principal.CredentialID, InstanceID: instanceID,
		InstanceGeneration: generation, RecoveryEpoch: service.epoch, SessionKey: sessionKey(instanceID), OuterScopes: principal.Scopes,
	}
	var status string
	if err := service.db.QueryRowContext(ctx, `SELECT version,status FROM credential_ceilings WHERE owner_id=$1 AND credential_id=$2`, principal.OwnerID, principal.CredentialID).Scan(&actor.CredentialVersion, &status); err != nil || status != "active" {
		if err == nil {
			err = ErrUnauthorized
		}
		return postgres.A3A4Actor{}, err
	}
	if err := service.db.QueryRowContext(ctx, `SELECT grant_id,version,status FROM grants WHERE owner_id=$1 AND project_id=$2 AND workflow_id IS NULL AND subject_key=$3 AND scope_key=$4`, principal.OwnerID, projectID, "agent/"+string(principal.AgentID), "project/"+string(projectID)).Scan(&actor.GrantID, &actor.GrantVersion, &status); err != nil || status != "active" {
		if errors.Is(err, sql.ErrNoRows) || err == nil {
			return postgres.A3A4Actor{}, ErrForbidden
		}
		return postgres.A3A4Actor{}, err
	}
	if err := service.db.QueryRowContext(ctx, `SELECT version,status FROM task_session_permissions WHERE owner_id=$1 AND task_id=$2 AND session_key=$3 AND agent_id=$4 AND instance_id=$5 AND instance_generation=$6`, principal.OwnerID, taskID, actor.SessionKey, principal.AgentID, instanceID, generation).Scan(&actor.SessionVersion, &status); err != nil || status != "active" {
		if err == nil {
			return postgres.A3A4Actor{}, ErrForbidden
		}
		return postgres.A3A4Actor{}, err
	}
	return actor, nil
}

func (service *Service) actorForLease(ctx context.Context, principal Principal, leaseID model.ID) (postgres.A3A4Actor, error) {
	var taskID, instanceID, agentID, credentialID model.ID
	var generation int64
	err := service.db.QueryRowContext(ctx, `SELECT task_id,instance_id,instance_generation,agent_id,credential_id FROM leases WHERE owner_id=$1 AND lease_id=$2`, principal.OwnerID, leaseID).Scan(&taskID, &instanceID, &generation, &agentID, &credentialID)
	if errors.Is(err, sql.ErrNoRows) {
		return postgres.A3A4Actor{}, ErrNotFound
	}
	if err != nil {
		return postgres.A3A4Actor{}, err
	}
	if agentID != principal.AgentID || credentialID != principal.CredentialID {
		return postgres.A3A4Actor{}, ErrForbidden
	}
	var projectID, workflowID model.ID
	if err := service.db.QueryRowContext(ctx, `SELECT project_id,workflow_id FROM workflows JOIN tasks USING(owner_id,workflow_id) WHERE workflows.owner_id=$1 AND task_id=$2`, principal.OwnerID, taskID).Scan(&projectID, &workflowID); err != nil {
		return postgres.A3A4Actor{}, err
	}
	return service.loadActor(ctx, principal, projectID, workflowID, taskID, instanceID, generation)
}

func (service *Service) taskFence(ctx context.Context, ownerID, taskID model.ID) int64 {
	var fence int64
	_ = service.db.QueryRowContext(ctx, `SELECT fence FROM tasks WHERE owner_id=$1 AND task_id=$2`, ownerID, taskID).Scan(&fence)
	return fence
}

func validDigest(value string) bool {
	if len(value) != 64 || strings.ToLower(value) != value {
		return false
	}
	_, err := hex.DecodeString(value)
	return err == nil
}
