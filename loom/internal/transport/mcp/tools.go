package mcp

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"strings"
	"time"

	"github.com/ningzio/agent-todo/loom/internal/hub"
	"github.com/ningzio/agent-todo/loom/internal/platform/postgres"
	"github.com/ningzio/agent-todo/loom/model"
)

type toolDefinition struct {
	Name        string         `json:"name"`
	Description string         `json:"description"`
	InputSchema map[string]any `json:"inputSchema"`
}

type toolDescriptor struct {
	toolDefinition
	Scope string
}

var toolRegistry = []toolDescriptor{
	tool("workflow_create", "Create a workflow and its initial task. Reuse idempotency_key for retries.", "workflow.create", []string{"project_id", "name", "command", "idempotency_key"}, map[string]any{
		"project_id": stringProperty("Project UUID"), "name": stringProperty("Workflow and root task name"), "command": stringArray("Command argv"),
		"environment": objectProperty("Environment variables"), "required_capabilities": stringArray("Required capability names"), "idempotency_key": stringProperty("Stable retry key"),
	}),
	tool("workflow_cancel", "Cancel a workflow at the expected graph revision.", "workflow.cancel", []string{"workflow_id", "expected_revision", "instance_id", "instance_generation"}, map[string]any{
		"workflow_id": stringProperty("Workflow UUID"), "expected_revision": integerProperty("Current graph revision"), "instance_id": stringProperty("Registered reviewer instance UUID"), "instance_generation": integerProperty("Registered instance generation"),
	}),
	tool("task_create", "Create a ready task inside an existing workflow. Reuse idempotency_key for retries.", "task.create", []string{"workflow_id", "expected_revision", "name", "command", "idempotency_key"}, map[string]any{
		"workflow_id": stringProperty("Workflow UUID"), "expected_revision": integerProperty("Current graph revision"), "name": stringProperty("Task name"), "command": stringArray("Command argv"),
		"environment": objectProperty("Environment variables"), "required_capabilities": stringArray("Required capability names"), "idempotency_key": stringProperty("Stable retry key"),
	}),
	tool("workflow_get", "Read a workflow and its current graph revision.", "workflow.read", []string{"workflow_id"}, map[string]any{"workflow_id": stringProperty("Workflow UUID")}),
	tool("task_list", "List tasks visible to this agent in a workflow or project.", "task.list", []string{"offset", "limit"}, map[string]any{
		"workflow_id": stringProperty("Optional workflow UUID"), "project_id": stringProperty("Optional project UUID"), "offset": integerProperty("Result offset"), "limit": integerProperty("Page size, at most 100"),
	}),
	tool("task_claim", "Claim one ready task for a registered agent instance.", "task.claim", []string{"workflow_id", "task_id", "instance_id", "instance_generation"}, map[string]any{
		"workflow_id": stringProperty("Workflow UUID"), "task_id": stringProperty("Task UUID"), "instance_id": stringProperty("Registered instance UUID"), "instance_generation": integerProperty("Registered instance generation"),
	}),
	toolSchema("task_start", "Mark a bound attempt as started.", "task.start", leaseSchema([]string{"task_id", "lease_id", "attempt_id", "fence", "idempotency_key"})),
	toolSchema("task_progress", "Report progress for a bound attempt.", "task.progress", leaseSchema([]string{"task_id", "lease_id", "attempt_id", "fence", "sequence", "idempotency_key"})),
	tool("task_submit", "Submit a successful result for a bound attempt. Reuse result_id, idempotency_key, and payload on retry.", "task.submit", []string{"task_id", "lease_id", "attempt_id", "fence", "result_id", "idempotency_key", "exit_code"}, map[string]any{
		"task_id": stringProperty("Task UUID"), "lease_id": stringProperty("Lease UUID"), "attempt_id": stringProperty("Attempt UUID"), "fence": integerProperty("Current task fence"),
		"result_id": stringProperty("Stable result UUID for retries"), "idempotency_key": stringProperty("Stable retry key"), "exit_code": integerProperty("Successful submission requires zero"), "message": stringProperty("Short result summary"),
		"artifacts": map[string]any{"type": "array", "items": map[string]any{"type": "object", "additionalProperties": false, "properties": map[string]any{
			"artifact_id": stringProperty("Artifact UUID"), "sha256": stringProperty("SHA-256 digest"), "size_bytes": integerProperty("Exact byte size"), "media_type": stringProperty("MIME type"), "role": stringProperty("Result artifact role"),
		}, "required": []string{"artifact_id", "sha256", "size_bytes", "media_type", "role"}}},
	}),
	toolSchema("task_heartbeat", "Renew a bound attempt lease.", "task.renew", leaseSchema([]string{"task_id", "lease_id", "attempt_id", "fence", "idempotency_key", "ttl_seconds"})),
	tool("task_get", "Read a task including its active attempt binding, revision, result, and open questions.", "task.read", []string{"task_id"}, map[string]any{"task_id": stringProperty("Task UUID")}),
	toolSchema("task_block", "Persist a blocked request for the current attempt. This leaves kernel state unchanged until a supervisor acts.", "task.block", taskQuestionSchema()),
	toolSchema("task_clarify", "Persist a clarification request for the current attempt.", "task.clarify", taskQuestionSchema()),
	tool("task_rework", "Rework a reviewed result using result_id and expected_revision bindings.", "task.rework", []string{"task_id", "result_id", "expected_revision", "message", "acceptance", "instance_id", "instance_generation"}, map[string]any{
		"task_id": stringProperty("Task UUID"), "workflow_id": stringProperty("Optional workflow UUID"), "result_id": stringProperty("Current rejected result UUID"), "expected_revision": integerProperty("Current workflow graph revision"),
		"message": stringProperty("Rework reason"), "acceptance": stringProperty("Acceptance criteria for the next attempt"), "instance_id": stringProperty("Registered reviewer instance UUID"), "instance_generation": integerProperty("Registered instance generation"),
	}),
	toolSchema("task_fail", "Persist a bound failure report for the daemon supervisor. The kernel applies retry policy after physical process exit is confirmed.", "task.fail", taskQuestionSchema()),
	tool("task_review", "Approve or reject a result, bound to result_id and expected_revision.", "task.review", []string{"task_id", "result_id", "expected_revision", "decision", "idempotency_key"}, map[string]any{
		"task_id": stringProperty("Task UUID"), "result_id": stringProperty("Result UUID"), "expected_revision": integerProperty("Current workflow graph revision"), "decision": map[string]any{"type": "string", "enum": []string{"approve", "reject"}},
		"message": stringProperty("Review reason"), "acceptance": stringProperty("Required criteria when rejecting"), "instance_id": stringProperty("Registered reviewer instance UUID for rejection"), "instance_generation": integerProperty("Registered instance generation"), "idempotency_key": stringProperty("Stable retry key"),
	}),
	tool("result_get", "Read a bounded byte page of a result payload and its artifact references.", "result.read", []string{"result_id", "offset", "length"}, map[string]any{
		"result_id": stringProperty("Result UUID"), "offset": integerProperty("Byte offset"), "length": integerProperty("Page length, at most 1 MiB"),
	}),
	tool("subscribe", "Subscribe this MCP session to project event notifications and retain a durable event cursor.", "subscription.manage", []string{"project_id", "instance_id", "instance_generation", "cursor"}, map[string]any{
		"project_id": stringProperty("Project UUID"), "instance_id": stringProperty("Registered instance UUID"), "instance_generation": integerProperty("Registered instance generation"), "cursor": integerProperty("Last durably processed event cursor"),
	}),
	tool("events_poll", "Poll persisted project events from a cursor. Notifications can be recovered by repeating this call.", "events.read", []string{"project_id", "cursor", "limit"}, map[string]any{
		"project_id": stringProperty("Project UUID"), "cursor": integerProperty("Last durably processed event cursor"), "limit": integerProperty("Page size, at most 100"),
	}),
	tool("workflow_wait", "Wait until a workflow revision advances or the workflow reaches a terminal state.", "workflow.read", []string{"workflow_id", "since_revision", "timeout_ms"}, map[string]any{
		"workflow_id": stringProperty("Workflow UUID"), "since_revision": integerProperty("Workflow graph revision"), "timeout_ms": integerProperty("Long-poll duration, at most 60000"),
	}),
	tool("agent_register", "Register or refresh an agent card. A manager may supply a new agent_id and a permission ceiling.", "agent.register", []string{"name", "capabilities", "idempotency_key"}, map[string]any{
		"agent_id": stringProperty("Optional target agent UUID"), "name": stringProperty("Agent name"), "description": stringProperty("Agent description"), "skills": stringArray("Agent skills"), "capabilities": map[string]any{"type": "object", "additionalProperties": map[string]any{"type": "boolean"}},
		"slot_capacity": integerProperty("Parallel execution slots"), "permissions": stringArray("Optional target agent MCP permission ceiling"), "idempotency_key": stringProperty("Stable retry key"),
	}),
	tool("token_create", "Create a scoped PAT for a registered agent. The credential value is returned once and never listed later.", "token.create", []string{"agent_id", "idempotency_key"}, map[string]any{
		"agent_id": stringProperty("Registered target agent UUID"), "scopes": stringArray("Optional scopes, constrained by the caller"), "idempotency_key": stringProperty("Stable retry key"),
	}),
	tool("token_revoke", "Revoke a token by metadata ID and terminate its active MCP sessions.", "token.revoke", []string{"token_id"}, map[string]any{"token_id": stringProperty("Token UUID")}),
	tool("token_list", "List token metadata without credential values or hashes.", "token.list", nil, map[string]any{"include_revoked": booleanProperty("Include revoked tokens")}),
	tool("agent_list", "List agent cards and permission metadata for this owner.", "agent.list", nil, map[string]any{}),
	tool("grant_create", "Create or reauthorize a project grant for an agent.", "grant.create", []string{"project_id", "agent_id", "actions", "idempotency_key"}, map[string]any{
		"project_id": stringProperty("Project UUID"), "agent_id": stringProperty("Target agent UUID"), "actions": stringArray("Allowed kernel actions"), "idempotency_key": stringProperty("Stable retry key"),
	}),
	tool("grant_revoke", "Revoke a project grant at the expected version.", "grant.revoke", []string{"grant_id", "expected_version"}, map[string]any{"grant_id": stringProperty("Grant UUID"), "expected_version": integerProperty("Current grant version")}),
	tool("grant_list", "List project grants for this owner.", "grant.list", nil, map[string]any{"project_id": stringProperty("Optional project UUID")}),
	tool("artifact_read_chunk", "Read an authorized artifact by artifact_id with byte offset and length.", "artifact.read", []string{"artifact_id", "task_id", "project_id", "offset", "length"}, map[string]any{
		"artifact_id": stringProperty("Artifact UUID"), "task_id": stringProperty("Owning task UUID"), "project_id": stringProperty("Owning project UUID"), "offset": integerProperty("Byte offset"), "length": integerProperty("Chunk size, at most 1 MiB"),
	}),
	tool("artifact_write_chunk", "Write a bounded artifact chunk. Chunks are byte-addressed and the final chunk verifies the declared SHA-256.", "artifact.write", []string{"upload_id", "offset", "data_base64", "expected_size", "expected_sha256", "media_type", "final"}, map[string]any{
		"upload_id": stringProperty("Stable upload UUID"), "offset": integerProperty("Byte offset"), "data_base64": stringProperty("Chunk bytes in base64"), "expected_size": integerProperty("Complete artifact byte size"),
		"expected_sha256": stringProperty("Complete artifact SHA-256"), "media_type": stringProperty("MIME type"), "final": booleanProperty("Whether this is the final chunk"),
	}),
}

func tool(name, description, scope string, required []string, properties map[string]any) toolDescriptor {
	if required == nil {
		required = []string{}
	}
	return toolDescriptor{toolDefinition: toolDefinition{Name: name, Description: description, InputSchema: map[string]any{"type": "object", "properties": properties, "required": required, "additionalProperties": false}}, Scope: scope}
}

func toolSchema(name, description, scope string, schema map[string]any) toolDescriptor {
	return toolDescriptor{toolDefinition: toolDefinition{Name: name, Description: description, InputSchema: schema}, Scope: scope}
}

func stringProperty(description string) map[string]any {
	return map[string]any{"type": "string", "description": description}
}
func integerProperty(description string) map[string]any {
	return map[string]any{"type": "integer", "minimum": 0, "description": description}
}
func booleanProperty(description string) map[string]any {
	return map[string]any{"type": "boolean", "description": description}
}
func stringArray(description string) map[string]any {
	return map[string]any{"type": "array", "items": map[string]any{"type": "string"}, "description": description}
}
func objectProperty(description string) map[string]any {
	return map[string]any{"type": "object", "additionalProperties": map[string]any{"type": "string"}, "description": description}
}

func leaseSchema(required []string) map[string]any {
	properties := map[string]any{"task_id": stringProperty("Task UUID"), "lease_id": stringProperty("Lease UUID"), "attempt_id": stringProperty("Attempt UUID"), "fence": integerProperty("Current task fence"), "idempotency_key": stringProperty("Stable retry key"), "sequence": integerProperty("Next progress sequence"), "ttl_seconds": integerProperty("Lease duration, at most 300 seconds")}
	return map[string]any{"type": "object", "properties": properties, "required": required, "additionalProperties": false}
}

func taskQuestionSchema() map[string]any {
	return map[string]any{"type": "object", "properties": map[string]any{
		"task_id": stringProperty("Task UUID"), "lease_id": stringProperty("Lease UUID"), "attempt_id": stringProperty("Attempt UUID"), "fence": integerProperty("Current task fence"),
		"message": stringProperty("Question or blocking reason"), "idempotency_key": stringProperty("Stable retry key"),
	}, "required": []string{"task_id", "lease_id", "attempt_id", "fence", "message", "idempotency_key"}, "additionalProperties": false}
}

func definitionsFor(scopes []string) []toolDefinition {
	var output []toolDefinition
	for _, descriptor := range toolRegistry {
		if scopeAllows(scopes, descriptor.Scope) {
			output = append(output, descriptor.toolDefinition)
		}
	}
	return output
}

func definitionByName(name string) (toolDescriptor, bool) {
	for _, descriptor := range toolRegistry {
		if descriptor.Name == name {
			return descriptor, true
		}
	}
	return toolDescriptor{}, false
}

func toolNames(definitions []toolDefinition) []string {
	result := make([]string, len(definitions))
	for index := range definitions {
		result[index] = definitions[index].Name
	}
	return result
}

func scopeAllows(scopes []string, scope string) bool {
	for _, candidate := range scopes {
		if candidate == scope {
			return true
		}
	}
	return false
}

type workflowCreateArgs struct {
	ProjectID            model.ID          `json:"project_id"`
	Name                 string            `json:"name"`
	Command              []string          `json:"command"`
	Environment          map[string]string `json:"environment"`
	RequiredCapabilities []string          `json:"required_capabilities"`
	IdempotencyKey       string            `json:"idempotency_key"`
}

type workflowCancelArgs struct {
	WorkflowID         model.ID `json:"workflow_id"`
	ExpectedRevision   int64    `json:"expected_revision"`
	InstanceID         model.ID `json:"instance_id,omitempty"`
	InstanceGeneration int64    `json:"instance_generation"`
}
type taskCreateArgs struct {
	WorkflowID           model.ID          `json:"workflow_id"`
	ExpectedRevision     int64             `json:"expected_revision"`
	Name                 string            `json:"name"`
	Command              []string          `json:"command"`
	Environment          map[string]string `json:"environment"`
	RequiredCapabilities []string          `json:"required_capabilities"`
	IdempotencyKey       string            `json:"idempotency_key"`
}
type taskListArgs struct {
	WorkflowID model.ID `json:"workflow_id"`
	ProjectID  model.ID `json:"project_id"`
	Offset     int      `json:"offset"`
	Limit      int      `json:"limit"`
}
type claimArgs struct {
	WorkflowID         model.ID `json:"workflow_id"`
	TaskID             model.ID `json:"task_id"`
	InstanceID         model.ID `json:"instance_id"`
	InstanceGeneration int64    `json:"instance_generation"`
}
type leaseArgs struct {
	TaskID         model.ID `json:"task_id"`
	LeaseID        model.ID `json:"lease_id"`
	AttemptID      model.ID `json:"attempt_id"`
	Fence          int64    `json:"fence"`
	IdempotencyKey string   `json:"idempotency_key"`
	Sequence       int64    `json:"sequence"`
	TTLSeconds     int64    `json:"ttl_seconds"`
}
type submitArgs struct {
	TaskID         model.ID                `json:"task_id"`
	LeaseID        model.ID                `json:"lease_id"`
	AttemptID      model.ID                `json:"attempt_id"`
	Fence          int64                   `json:"fence"`
	ResultID       model.ID                `json:"result_id"`
	IdempotencyKey string                  `json:"idempotency_key"`
	ExitCode       int                     `json:"exit_code"`
	Message        string                  `json:"message"`
	Artifacts      []hub.ArtifactReference `json:"artifacts"`
}
type taskIDArgs struct {
	TaskID model.ID `json:"task_id"`
}
type taskQuestionArgs struct {
	TaskID         model.ID `json:"task_id"`
	LeaseID        model.ID `json:"lease_id"`
	AttemptID      model.ID `json:"attempt_id"`
	Fence          int64    `json:"fence"`
	Message        string   `json:"message"`
	IdempotencyKey string   `json:"idempotency_key"`
}
type reworkArgs struct {
	TaskID             model.ID `json:"task_id"`
	WorkflowID         model.ID `json:"workflow_id"`
	ResultID           model.ID `json:"result_id"`
	ExpectedRevision   int64    `json:"expected_revision"`
	Message            string   `json:"message"`
	Acceptance         string   `json:"acceptance"`
	InstanceID         model.ID `json:"instance_id"`
	InstanceGeneration int64    `json:"instance_generation"`
}
type reviewArgs struct {
	TaskID             model.ID `json:"task_id"`
	ResultID           model.ID `json:"result_id"`
	ExpectedRevision   int64    `json:"expected_revision"`
	Decision           string   `json:"decision"`
	Message            string   `json:"message"`
	Acceptance         string   `json:"acceptance"`
	InstanceID         model.ID `json:"instance_id,omitempty"`
	InstanceGeneration int64    `json:"instance_generation"`
	IdempotencyKey     string   `json:"idempotency_key"`
}
type resultArgs struct {
	ResultID model.ID `json:"result_id"`
	Offset   int64    `json:"offset"`
	Length   int      `json:"length"`
}
type subscribeArgs struct {
	ProjectID          model.ID `json:"project_id"`
	InstanceID         model.ID `json:"instance_id"`
	InstanceGeneration int64    `json:"instance_generation"`
	Cursor             int64    `json:"cursor"`
}
type eventsArgs struct {
	ProjectID model.ID `json:"project_id"`
	Cursor    int64    `json:"cursor"`
	Limit     int      `json:"limit"`
}
type waitArgs struct {
	WorkflowID    model.ID `json:"workflow_id"`
	SinceRevision int64    `json:"since_revision"`
	TimeoutMS     int      `json:"timeout_ms"`
}
type registerArgs struct {
	AgentID        model.ID        `json:"agent_id,omitempty"`
	Name           string          `json:"name"`
	Description    string          `json:"description"`
	Skills         []string        `json:"skills"`
	Capabilities   map[string]bool `json:"capabilities"`
	SlotCapacity   int             `json:"slot_capacity"`
	Permissions    []string        `json:"permissions"`
	IdempotencyKey string          `json:"idempotency_key"`
}
type tokenCreateArgs struct {
	AgentID        model.ID `json:"agent_id"`
	Scopes         []string `json:"scopes"`
	IdempotencyKey string   `json:"idempotency_key"`
}
type tokenRevokeArgs struct {
	TokenID model.ID `json:"token_id"`
}
type tokenListArgs struct {
	IncludeRevoked bool `json:"include_revoked"`
}
type grantCreateArgs struct {
	ProjectID      model.ID `json:"project_id"`
	AgentID        model.ID `json:"agent_id"`
	Actions        []string `json:"actions"`
	IdempotencyKey string   `json:"idempotency_key"`
}
type grantRevokeArgs struct {
	GrantID         model.ID `json:"grant_id"`
	ExpectedVersion int64    `json:"expected_version"`
}
type grantListArgs struct {
	ProjectID model.ID `json:"project_id"`
}
type artifactReadArgs struct {
	ArtifactID model.ID `json:"artifact_id"`
	TaskID     model.ID `json:"task_id"`
	ProjectID  model.ID `json:"project_id"`
	Offset     int64    `json:"offset"`
	Length     int      `json:"length"`
}
type artifactWriteArgs struct {
	UploadID       model.ID `json:"upload_id"`
	Offset         int64    `json:"offset"`
	DataBase64     string   `json:"data_base64"`
	ExpectedSize   int64    `json:"expected_size"`
	ExpectedSHA256 string   `json:"expected_sha256"`
	MediaType      string   `json:"media_type"`
	Final          bool     `json:"final"`
}

func dispatchTool(ctx context.Context, service *hub.Service, sess *session, principal hub.Principal, name string, raw json.RawMessage) (any, error) {
	switch name {
	case "workflow_create":
		var args workflowCreateArgs
		if err := strictDecode(raw, &args); err != nil {
			return nil, hub.ErrForbidden
		}
		return service.CreateWorkflowIdempotent(ctx, principal, hub.WorkflowRequest{ProjectID: args.ProjectID, Name: args.Name, Command: args.Command, Environment: args.Environment, RequiredCapabilities: args.RequiredCapabilities}, args.IdempotencyKey)
	case "workflow_cancel":
		var args workflowCancelArgs
		if err := strictDecode(raw, &args); err != nil {
			return nil, hub.ErrForbidden
		}
		workflow, err := service.GetWorkflow(ctx, principal, args.WorkflowID)
		if err != nil {
			return nil, err
		}
		if workflow.GraphRev != args.ExpectedRevision {
			return nil, hub.ErrConflict
		}
		if err := service.CancelWorkflow(ctx, principal, args.WorkflowID, args.InstanceID, args.InstanceGeneration); err != nil {
			return nil, err
		}
		return map[string]any{"workflow_id": args.WorkflowID, "status": "cancelled", "revision": args.ExpectedRevision}, nil
	case "task_create":
		var args taskCreateArgs
		if err := strictDecode(raw, &args); err != nil {
			return nil, hub.ErrForbidden
		}
		return service.CreateTask(ctx, principal, hub.TaskCreateRequest{WorkflowID: args.WorkflowID, ExpectedRevision: args.ExpectedRevision, Name: args.Name, Command: args.Command, Environment: args.Environment, RequiredCapabilities: args.RequiredCapabilities}, args.IdempotencyKey)
	case "workflow_get":
		var args struct {
			WorkflowID model.ID `json:"workflow_id"`
		}
		if err := strictDecode(raw, &args); err != nil {
			return nil, hub.ErrForbidden
		}
		return service.GetWorkflow(ctx, principal, args.WorkflowID)
	case "task_list":
		var args taskListArgs
		if err := strictDecode(raw, &args); err != nil {
			return nil, hub.ErrForbidden
		}
		if args.Limit == 0 {
			args.Limit = 50
		}
		return service.ListTasks(ctx, principal, args.WorkflowID, args.ProjectID, args.Offset, args.Limit)
	case "task_claim":
		var args claimArgs
		if err := strictDecode(raw, &args); err != nil {
			return nil, hub.ErrForbidden
		}
		return service.Claim(ctx, principal, hub.ClaimRequest{WorkflowID: args.WorkflowID, TaskID: args.TaskID, InstanceID: args.InstanceID, Generation: args.InstanceGeneration})
	case "task_start", "task_progress", "task_heartbeat":
		var args leaseArgs
		if err := strictDecode(raw, &args); err != nil {
			return nil, hub.ErrForbidden
		}
		if err := service.ValidateAttempt(ctx, principal, args.TaskID, args.LeaseID, args.AttemptID, args.Fence); err != nil {
			return nil, err
		}
		request := hub.LeaseRequest{LeaseID: args.LeaseID, IdempotencyKey: args.IdempotencyKey, Sequence: args.Sequence, TTLSeconds: args.TTLSeconds}
		switch name {
		case "task_start":
			return service.Start(ctx, principal, request)
		case "task_progress":
			return service.Progress(ctx, principal, request)
		default:
			return service.Renew(ctx, principal, request)
		}
	case "task_submit":
		var args submitArgs
		if err := strictDecode(raw, &args); err != nil {
			return nil, hub.ErrForbidden
		}
		if err := service.ValidateSubmissionBinding(ctx, principal, args.TaskID, args.LeaseID, args.AttemptID, args.Fence); err != nil {
			return nil, err
		}
		resultID, err := service.Submit(ctx, principal, hub.SubmitRequest{LeaseID: args.LeaseID, ResultID: args.ResultID, IdempotencyKey: args.IdempotencyKey, ExitCode: args.ExitCode, Artifacts: args.Artifacts, Message: args.Message})
		if err != nil {
			return nil, err
		}
		return map[string]any{"task_id": args.TaskID, "attempt_id": args.AttemptID, "fence": args.Fence, "result_id": resultID}, nil
	case "task_get":
		var args taskIDArgs
		if err := strictDecode(raw, &args); err != nil {
			return nil, hub.ErrForbidden
		}
		return service.GetTask(ctx, principal, args.TaskID)
	case "task_block", "task_clarify", "task_fail":
		var args taskQuestionArgs
		if err := strictDecode(raw, &args); err != nil {
			return nil, hub.ErrForbidden
		}
		req := hub.TaskActionRequest{TaskID: args.TaskID, LeaseID: args.LeaseID, AttemptID: args.AttemptID, Fence: args.Fence, Message: args.Message, IdempotencyKey: args.IdempotencyKey}
		if name == "task_fail" {
			return service.FailTask(ctx, principal, req)
		}
		kind := "block"
		if name == "task_clarify" {
			kind = "clarify"
		}
		return service.CreateTaskQuestion(ctx, principal, req, kind)
	case "task_rework":
		var args reworkArgs
		if err := strictDecode(raw, &args); err != nil {
			return nil, hub.ErrForbidden
		}
		req := hub.TaskActionRequest{TaskID: args.TaskID, WorkflowID: args.WorkflowID, ResultID: args.ResultID, ExpectedRevision: args.ExpectedRevision, Message: args.Message, Acceptance: args.Acceptance, InstanceID: args.InstanceID, Generation: args.InstanceGeneration}
		if err := service.ReworkTask(ctx, principal, req); err != nil {
			return nil, err
		}
		return map[string]any{"task_id": args.TaskID, "result_id": args.ResultID, "status": "rework_requested"}, nil
	case "task_review":
		var args reviewArgs
		if err := strictDecode(raw, &args); err != nil {
			return nil, hub.ErrForbidden
		}
		memoInput := args
		return memoized(sess, "task.review", args.IdempotencyKey, memoInput, func() (any, error) {
			id, err := service.ReviewTask(ctx, principal, hub.TaskActionRequest{TaskID: args.TaskID, ResultID: args.ResultID, ExpectedRevision: args.ExpectedRevision, Decision: args.Decision, Message: args.Message, Acceptance: args.Acceptance, InstanceID: args.InstanceID, Generation: args.InstanceGeneration})
			return map[string]any{"review_id": id, "task_id": args.TaskID, "result_id": args.ResultID, "decision": args.Decision}, err
		})
	case "result_get":
		var args resultArgs
		if err := strictDecode(raw, &args); err != nil || args.Offset < 0 || args.Length < 1 || args.Length > 1<<20 {
			return nil, hub.ErrForbidden
		}
		record, err := service.GetResult(ctx, principal, args.ResultID)
		if err != nil {
			return nil, err
		}
		payload := []byte(record.Payload)
		if args.Offset > int64(len(payload)) {
			return nil, hub.ErrForbidden
		}
		end := args.Offset + int64(args.Length)
		if end > int64(len(payload)) {
			end = int64(len(payload))
		}
		digest := sha256.Sum256(payload)
		return map[string]any{"result_id": record.ID, "task_id": record.TaskID, "version": record.Version, "status": record.Status, "cause": record.Cause, "artifacts": record.Artifacts,
			"payload_sha256": hex.EncodeToString(digest[:]), "total_bytes": len(payload), "offset": args.Offset, "next_offset": end, "eof": end == int64(len(payload)), "payload_base64": base64.StdEncoding.EncodeToString(payload[args.Offset:end])}, nil
	case "subscribe":
		var args subscribeArgs
		if err := strictDecode(raw, &args); err != nil {
			return nil, hub.ErrForbidden
		}
		binding, err := service.Subscribe(ctx, principal, args.ProjectID, args.InstanceID, "subscribe", postgres.Subscription{Target: string(args.InstanceID)})
		if err != nil {
			return nil, err
		}
		sess.addSubscription(args.ProjectID, args.Cursor)
		return map[string]any{"subscription_id": binding.ID, "revision": binding.Revision, "project_id": args.ProjectID, "cursor": args.Cursor}, nil
	case "events_poll":
		var args eventsArgs
		if err := strictDecode(raw, &args); err != nil {
			return nil, hub.ErrForbidden
		}
		if args.Limit == 0 {
			args.Limit = 50
		}
		return service.PollEvents(ctx, principal, args.ProjectID, args.Cursor, args.Limit)
	case "workflow_wait":
		var args waitArgs
		if err := strictDecode(raw, &args); err != nil || args.SinceRevision < 0 || args.TimeoutMS < 0 || args.TimeoutMS > 60000 {
			return nil, hub.ErrForbidden
		}
		deadline := time.NewTimer(time.Duration(args.TimeoutMS) * time.Millisecond)
		defer deadline.Stop()
		poll := time.NewTicker(200 * time.Millisecond)
		defer poll.Stop()
		for {
			workflow, err := service.GetWorkflow(ctx, principal, args.WorkflowID)
			if err != nil {
				return nil, err
			}
			if workflow.GraphRev > args.SinceRevision || workflow.Status == "succeeded" || workflow.Status == "failed" || workflow.Status == "cancelled" {
				return workflow, nil
			}
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-deadline.C:
				return workflow, nil
			case <-poll.C:
			}
		}
	case "agent_register":
		var args registerArgs
		if err := strictDecode(raw, &args); err != nil {
			return nil, hub.ErrForbidden
		}
		return memoized(sess, "agent.register", args.IdempotencyKey, args, func() (any, error) {
			return service.RegisterAgentFor(ctx, principal, args.AgentID, hub.AgentCard{Name: args.Name, Description: args.Description, Skills: args.Skills, Capabilities: args.Capabilities, SlotCapacity: args.SlotCapacity}, args.Permissions)
		})
	case "token_create":
		var args tokenCreateArgs
		if err := strictDecode(raw, &args); err != nil {
			return nil, hub.ErrForbidden
		}
		return memoized(sess, "token.create", args.IdempotencyKey, args, func() (any, error) { return service.CreateToken(ctx, principal, args.AgentID, args.Scopes) })
	case "token_revoke":
		var args tokenRevokeArgs
		if err := strictDecode(raw, &args); err != nil {
			return nil, hub.ErrForbidden
		}
		if err := service.RevokeToken(ctx, principal, args.TokenID); err != nil {
			return nil, err
		}
		return map[string]any{"token_id": args.TokenID, "status": "revoked"}, nil
	case "token_list":
		var args tokenListArgs
		if err := strictDecode(raw, &args); err != nil {
			return nil, hub.ErrForbidden
		}
		return service.ListTokens(ctx, principal, args.IncludeRevoked)
	case "agent_list":
		var args struct{}
		if err := strictDecode(raw, &args); err != nil {
			return nil, hub.ErrForbidden
		}
		return service.ListAgents(ctx, principal)
	case "grant_create":
		var args grantCreateArgs
		if err := strictDecode(raw, &args); err != nil {
			return nil, hub.ErrForbidden
		}
		return memoized(sess, "grant.create", args.IdempotencyKey, args, func() (any, error) {
			return service.CreateGrant(ctx, principal, args.ProjectID, args.AgentID, args.Actions)
		})
	case "grant_revoke":
		var args grantRevokeArgs
		if err := strictDecode(raw, &args); err != nil {
			return nil, hub.ErrForbidden
		}
		return service.RevokeGrant(ctx, principal, args.GrantID, args.ExpectedVersion)
	case "grant_list":
		var args grantListArgs
		if err := strictDecode(raw, &args); err != nil {
			return nil, hub.ErrForbidden
		}
		return service.ListGrants(ctx, principal, args.ProjectID)
	case "artifact_read_chunk":
		var args artifactReadArgs
		if err := strictDecode(raw, &args); err != nil {
			return nil, hub.ErrForbidden
		}
		chunk, ref, eof, err := service.ReadArtifactChunk(ctx, principal, args.ArtifactID, args.TaskID, args.ProjectID, args.Offset, args.Length)
		if err != nil {
			return nil, err
		}
		return map[string]any{"artifact": ref, "offset": args.Offset, "next_offset": args.Offset + int64(len(chunk)), "total_bytes": ref.Size, "eof": eof, "data_base64": base64.StdEncoding.EncodeToString(chunk)}, nil
	case "artifact_write_chunk":
		var args artifactWriteArgs
		if err := strictDecode(raw, &args); err != nil {
			return nil, hub.ErrForbidden
		}
		data, err := base64.StdEncoding.DecodeString(args.DataBase64)
		if err != nil || len(data) > 1<<20 {
			return nil, hub.ErrForbidden
		}
		return service.WriteArtifactChunk(ctx, principal, hub.ArtifactWriteChunkRequest{UploadID: args.UploadID, Offset: args.Offset, Data: data, ExpectedSize: args.ExpectedSize, ExpectedSHA256: args.ExpectedSHA256, MediaType: args.MediaType, Final: args.Final})
	default:
		return nil, errors.New("unknown tool")
	}
}

func memoized(sess *session, operation, key string, input any, create func() (any, error)) (any, error) {
	if strings.TrimSpace(key) == "" || len(key) > 256 || strings.TrimSpace(key) != key {
		return nil, hub.ErrForbidden
	}
	encodedInput, err := json.Marshal(input)
	if err != nil {
		return nil, err
	}
	digest := sha256.Sum256(encodedInput)
	key = operation + "/" + key
	sess.mu.Lock()
	defer sess.mu.Unlock()
	if previous, exists := sess.receipts[key]; exists {
		if previous.digest != hex.EncodeToString(digest[:]) {
			return nil, hub.ErrConflict
		}
		return json.RawMessage(append([]byte(nil), previous.result...)), nil
	}
	if len(sess.receipts) >= 2048 {
		return nil, hub.ErrConflict
	}
	value, err := create()
	if err != nil {
		return nil, err
	}
	encoded, err := json.Marshal(value)
	if err != nil {
		return nil, err
	}
	sess.receipts[key] = callReceipt{digest: hex.EncodeToString(digest[:]), result: append(json.RawMessage(nil), encoded...)}
	return value, nil
}
