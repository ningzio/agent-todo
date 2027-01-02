//go:build pg

package mcp

import (
	"bufio"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	_ "github.com/jackc/pgx/v5/stdlib"
	"github.com/ningzio/agent-todo/loom/internal/blobstore"
	"github.com/ningzio/agent-todo/loom/internal/hub"
	"github.com/ningzio/agent-todo/loom/model"
)

type testToolResult struct {
	IsError    bool            `json:"isError"`
	Structured json.RawMessage `json:"structuredContent"`
	Content    []struct {
		Text string `json:"text"`
	} `json:"content"`
}

type testRPCResponse struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id"`
	Result  json.RawMessage `json:"result"`
	Error   *rpcError       `json:"error"`
}

func openMCPFixture(t *testing.T) (*hub.Service, *sql.DB) {
	t.Helper()
	dsn := os.Getenv("LOOM_PG_FIXTURE_DSN")
	if dsn == "" {
		t.Skip("LOOM_PG_FIXTURE_DSN is required for MCP PostgreSQL integration tests")
	}
	db, err := sql.Open("pgx", dsn)
	if err != nil {
		t.Fatal(err)
	}
	db.SetMaxOpenConns(16)
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	if err := db.PingContext(ctx); err != nil {
		_ = db.Close()
		t.Fatal(err)
	}
	blobs, err := blobstore.NewLocal(t.TempDir())
	if err != nil {
		_ = db.Close()
		t.Fatal(err)
	}
	service, err := hub.New(ctx, db, t.TempDir()+"/audit", blobs)
	if err != nil {
		_ = db.Close()
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	return service, db
}

func TestMCPMainChainIdempotentSubmitAndCursorRecovery(t *testing.T) {
	service, db := openMCPFixture(t)
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	owner, agent := mustID(t), mustID(t)
	issued, err := service.IssuePAT(ctx, owner, agent, nil)
	if err != nil {
		t.Fatal(err)
	}
	mcpServer := New(context.Background(), service)
	httpServer := httptest.NewServer(mcpServer)
	defer httpServer.Close()
	sessionID := initializeClient(t, httpServer.Client(), httpServer.URL, issued.Value)
	listed := listTools(t, httpServer.Client(), httpServer.URL, issued.Value, sessionID)
	if len(listed) == 0 {
		t.Fatal("tools/list returned no tools")
	}
	retrySessionID := initializeClient(t, httpServer.Client(), httpServer.URL, issued.Value)

	projectID := mustID(t)
	workflowResult := callTool(t, httpServer.Client(), httpServer.URL, issued.Value, sessionID, "workflow_create", map[string]any{
		"project_id": projectID, "name": "mcp chain", "command": []string{"/bin/echo", "mcp-result"}, "required_capabilities": []string{"shell.exec"}, "idempotency_key": "workflow-once",
	})
	workflow := decodeStructured[hub.Workflow](t, workflowResult)
	if workflow.ID == "" {
		t.Fatalf("workflow creation returned no ID: %+v", workflowResult)
	}
	replayedWorkflow := decodeStructured[hub.Workflow](t, callTool(t, httpServer.Client(), httpServer.URL, issued.Value, retrySessionID, "workflow_create", map[string]any{
		"project_id": projectID, "name": "mcp chain", "command": []string{"/bin/echo", "mcp-result"}, "required_capabilities": []string{"shell.exec"}, "idempotency_key": "workflow-once",
	}))
	if replayedWorkflow.ID != workflow.ID {
		t.Fatalf("workflow retry returned %s, expected %s", replayedWorkflow.ID, workflow.ID)
	}

	instance := decodeStructured[hub.AgentInstance](t, callTool(t, httpServer.Client(), httpServer.URL, issued.Value, sessionID, "agent_register", map[string]any{
		"name": "mcp worker", "capabilities": map[string]bool{"shell.exec": true}, "slot_capacity": 1, "idempotency_key": "agent-once",
	}))
	claimed := decodeStructured[hub.ClaimedTask](t, callTool(t, httpServer.Client(), httpServer.URL, issued.Value, sessionID, "task_claim", map[string]any{
		"workflow_id": workflow.ID, "task_id": workflow.FinalTaskID, "instance_id": instance.ID, "instance_generation": instance.Generation,
	}))
	if claimed.LeaseID == "" || claimed.AttemptID == "" || claimed.Fence < 1 {
		t.Fatalf("claim did not return attempt binding: %+v", claimed)
	}
	callTool(t, httpServer.Client(), httpServer.URL, issued.Value, sessionID, "task_start", map[string]any{
		"task_id": claimed.TaskID, "lease_id": claimed.LeaseID, "attempt_id": claimed.AttemptID, "fence": claimed.Fence, "idempotency_key": "start-once",
	})

	initialEvents := decodeStructured[hub.EventPage](t, callTool(t, httpServer.Client(), httpServer.URL, issued.Value, sessionID, "events_poll", map[string]any{
		"project_id": projectID, "cursor": 0, "limit": 100,
	}))
	callTool(t, httpServer.Client(), httpServer.URL, issued.Value, sessionID, "subscribe", map[string]any{
		"project_id": projectID, "instance_id": instance.ID, "instance_generation": instance.Generation, "cursor": initialEvents.NextCursor,
	})
	streamCtx, stopStream := context.WithCancel(t.Context())
	defer stopStream()
	streamRequest, err := http.NewRequestWithContext(streamCtx, http.MethodGet, httpServer.URL+endpointPath, nil)
	if err != nil {
		t.Fatal(err)
	}
	streamRequest.Header.Set("Authorization", "Bearer "+issued.Value)
	streamRequest.Header.Set("Mcp-Session-Id", sessionID)
	streamRequest.Header.Set("Accept", "text/event-stream")
	streamResponse, err := httpServer.Client().Do(streamRequest)
	if err != nil {
		stopStream()
		t.Fatal(err)
	}
	if streamResponse.StatusCode != http.StatusOK {
		_ = streamResponse.Body.Close()
		stopStream()
		t.Fatalf("MCP notification stream status = %d", streamResponse.StatusCode)
	}
	artifactData := []byte("artifact chunk content")
	digest := sha256.Sum256(artifactData)
	artifact := decodeStructured[hub.ArtifactWriteChunkResult](t, callTool(t, httpServer.Client(), httpServer.URL, issued.Value, sessionID, "artifact_write_chunk", map[string]any{
		"upload_id": mustID(t), "offset": 0, "data_base64": base64.StdEncoding.EncodeToString(artifactData), "expected_size": len(artifactData),
		"expected_sha256": hex.EncodeToString(digest[:]), "media_type": "text/plain", "final": true,
	}))
	if artifact.Artifact == nil || !artifact.Complete {
		t.Fatalf("artifact upload did not finish: %+v", artifact)
	}

	submitArgs := map[string]any{
		"task_id": claimed.TaskID, "lease_id": claimed.LeaseID, "attempt_id": claimed.AttemptID, "fence": claimed.Fence,
		"result_id": mustID(t), "idempotency_key": "submit-once", "exit_code": 0, "message": "done",
		"artifacts": []map[string]any{{"artifact_id": artifact.Artifact.ID, "sha256": artifact.Artifact.Digest, "size_bytes": artifact.Artifact.Size, "media_type": artifact.Artifact.MediaType, "role": "stdout"}},
	}
	firstSubmit := callTool(t, httpServer.Client(), httpServer.URL, issued.Value, sessionID, "task_submit", submitArgs)
	if firstSubmit.IsError {
		t.Fatalf("task_submit failed: %+v", firstSubmit)
	}
	// Let the server write the event to the unconsumed SSE stream, then drop the
	// stream as a client that lost the notification would. The stored cursor
	// remains available through events_poll.
	mcpServer.mu.RLock()
	streamSession := mcpServer.sessions[sessionID]
	mcpServer.mu.RUnlock()
	if streamSession == nil {
		t.Fatal("MCP session disappeared before notification delivery")
	}
	deliveryDeadline := time.After(2 * time.Second)
	for {
		if streamSession.subscriptionSnapshot()[projectID] > initialEvents.NextCursor {
			break
		}
		select {
		case <-deliveryDeadline:
			_ = streamResponse.Body.Close()
			stopStream()
			t.Fatal("SSE server did not attempt the result notification")
		case <-time.After(10 * time.Millisecond):
		}
	}
	stopStream()
	_ = streamResponse.Body.Close()
	secondSubmit := callTool(t, httpServer.Client(), httpServer.URL, issued.Value, retrySessionID, "task_submit", submitArgs)
	if secondSubmit.IsError {
		t.Fatalf("idempotent task_submit replay failed: %+v", secondSubmit)
	}
	first := decodeStructured[map[string]any](t, firstSubmit)
	second := decodeStructured[map[string]any](t, secondSubmit)
	if first["result_id"] != second["result_id"] {
		t.Fatalf("submit retry changed result: %v vs %v", first, second)
	}

	resultID := model.ID(first["result_id"].(string))
	page := decodeStructured[map[string]any](t, callTool(t, httpServer.Client(), httpServer.URL, issued.Value, sessionID, "result_get", map[string]any{
		"result_id": resultID, "offset": 0, "length": 2048,
	}))
	if page["result_id"] != string(resultID) || page["eof"] != true {
		t.Fatalf("result page did not return the committed result: %v", page)
	}
	refs, ok := page["artifacts"].([]any)
	if !ok || len(refs) != 1 {
		t.Fatalf("result did not contain one artifact reference: %v", page["artifacts"])
	}

	readChunk := decodeStructured[map[string]any](t, callTool(t, httpServer.Client(), httpServer.URL, issued.Value, sessionID, "artifact_read_chunk", map[string]any{
		"artifact_id": artifact.Artifact.ID, "task_id": claimed.TaskID, "project_id": projectID, "offset": 0, "length": len(artifactData),
	}))
	decoded, err := base64.StdEncoding.DecodeString(readChunk["data_base64"].(string))
	if err != nil || string(decoded) != string(artifactData) {
		t.Fatalf("artifact chunk mismatch: %q, %v", decoded, err)
	}

	// Cursor polling recovers the event whose SSE delivery was not consumed,
	// without claiming or executing the task again.
	recovered := decodeStructured[hub.EventPage](t, callTool(t, httpServer.Client(), httpServer.URL, issued.Value, sessionID, "events_poll", map[string]any{
		"project_id": projectID, "cursor": initialEvents.NextCursor, "limit": 100,
	}))
	foundResultEvent := false
	for _, event := range recovered.Events {
		if event.Type == "result.submitted" {
			foundResultEvent = true
		}
	}
	if !foundResultEvent {
		t.Fatalf("poll did not recover result notification after cursor %d: %+v", initialEvents.NextCursor, recovered)
	}
	var attempts int
	if err := db.QueryRowContext(ctx, `SELECT count(*) FROM attempts WHERE owner_id=$1 AND task_id=$2`, owner, workflow.FinalTaskID).Scan(&attempts); err != nil {
		t.Fatal(err)
	}
	if attempts != 1 {
		t.Fatalf("lost-response retry ran %d attempts, expected one", attempts)
	}
	finalWorkflow := decodeStructured[hub.Workflow](t, callTool(t, httpServer.Client(), httpServer.URL, issued.Value, sessionID, "workflow_get", map[string]any{"workflow_id": workflow.ID}))
	if finalWorkflow.Status != "succeeded" {
		t.Fatalf("workflow status = %s", finalWorkflow.Status)
	}
}

func TestMCPTaskAndManagementTools(t *testing.T) {
	service, _ := openMCPFixture(t)
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	owner, agent := mustID(t), mustID(t)
	issued, err := service.IssuePAT(ctx, owner, agent, nil)
	if err != nil {
		t.Fatal(err)
	}
	httpServer := httptest.NewServer(New(context.Background(), service))
	defer httpServer.Close()
	client := httpServer.Client()
	sessionID := initializeClient(t, client, httpServer.URL, issued.Value)
	projectID := mustID(t)
	workflow := decodeStructured[hub.Workflow](t, callTool(t, client, httpServer.URL, issued.Value, sessionID, "workflow_create", map[string]any{
		"project_id": projectID, "name": "surface coverage", "command": []string{"/bin/echo", "root"}, "idempotency_key": "surface-workflow",
	}))
	created := decodeStructured[hub.TaskInfo](t, callTool(t, client, httpServer.URL, issued.Value, sessionID, "task_create", map[string]any{
		"workflow_id": workflow.ID, "expected_revision": workflow.GraphRev, "name": "child", "command": []string{"/bin/echo", "child"}, "idempotency_key": "surface-task",
	}))
	replayed := decodeStructured[hub.TaskInfo](t, callTool(t, client, httpServer.URL, issued.Value, sessionID, "task_create", map[string]any{
		"workflow_id": workflow.ID, "expected_revision": workflow.GraphRev, "name": "child", "command": []string{"/bin/echo", "child"}, "idempotency_key": "surface-task",
	}))
	if created.ID == "" || replayed.ID != created.ID {
		t.Fatalf("task_create replay changed the task ID: first=%+v replay=%+v", created, replayed)
	}
	gotTask := decodeStructured[hub.TaskInfo](t, callTool(t, client, httpServer.URL, issued.Value, sessionID, "task_get", map[string]any{"task_id": created.ID}))
	if gotTask.ID != created.ID || gotTask.WorkflowID != workflow.ID || gotTask.Brief.Name != "child" {
		t.Fatalf("task_get returned %+v", gotTask)
	}
	filtered := decodeStructured[[]hub.TaskInfo](t, callTool(t, client, httpServer.URL, issued.Value, sessionID, "task_list", map[string]any{
		"workflow_id": workflow.ID, "project_id": projectID, "offset": 0, "limit": 10,
	}))
	if len(filtered) != 2 {
		t.Fatalf("filtered task_list returned %d tasks, expected root and child", len(filtered))
	}
	unfiltered := decodeStructured[[]hub.TaskInfo](t, callTool(t, client, httpServer.URL, issued.Value, sessionID, "task_list", map[string]any{"offset": 0, "limit": 100}))
	if len(unfiltered) < len(filtered) {
		t.Fatalf("unfiltered task_list returned %d tasks, expected at least %d", len(unfiltered), len(filtered))
	}

	instance := decodeStructured[hub.AgentInstance](t, callTool(t, client, httpServer.URL, issued.Value, sessionID, "agent_register", map[string]any{
		"name": "surface worker", "capabilities": map[string]bool{"shell.exec": true}, "slot_capacity": 1, "idempotency_key": "surface-agent",
	}))
	claimed := decodeStructured[hub.ClaimedTask](t, callTool(t, client, httpServer.URL, issued.Value, sessionID, "task_claim", map[string]any{
		"workflow_id": workflow.ID, "task_id": workflow.FinalTaskID, "instance_id": instance.ID, "instance_generation": instance.Generation,
	}))
	if claimed.LeaseID == "" || claimed.AttemptID == "" || claimed.Fence < 1 {
		t.Fatalf("task_claim returned no attempt binding: %+v", claimed)
	}
	callTool(t, client, httpServer.URL, issued.Value, sessionID, "task_start", map[string]any{
		"task_id": claimed.TaskID, "lease_id": claimed.LeaseID, "attempt_id": claimed.AttemptID, "fence": claimed.Fence, "idempotency_key": "surface-start",
	})
	resultID := mustID(t)
	submitted := callTool(t, client, httpServer.URL, issued.Value, sessionID, "task_submit", map[string]any{
		"task_id": claimed.TaskID, "lease_id": claimed.LeaseID, "attempt_id": claimed.AttemptID, "fence": claimed.Fence,
		"result_id": resultID, "idempotency_key": "surface-submit", "exit_code": 0, "message": "surface test result",
	})
	if submitted.IsError {
		t.Fatalf("task_submit failed: %+v", submitted)
	}
	approved := callTool(t, client, httpServer.URL, issued.Value, sessionID, "task_review", map[string]any{
		"task_id": claimed.TaskID, "result_id": resultID, "expected_revision": created.WorkflowRevision,
		"decision": "approve", "idempotency_key": "surface-review",
	})
	if approved.IsError {
		t.Fatalf("task_review failed: %+v", approved)
	}
	reworked := callTool(t, client, httpServer.URL, issued.Value, sessionID, "task_rework", map[string]any{
		"task_id": claimed.TaskID, "workflow_id": workflow.ID, "result_id": resultID, "expected_revision": created.WorkflowRevision,
		"message": "exercise bound rework", "acceptance": "submit a replacement result", "instance_id": instance.ID, "instance_generation": instance.Generation,
	})
	if reworked.IsError {
		t.Fatalf("task_rework failed: %+v", reworked)
	}

	secondaryAgentID := mustID(t)
	secondary := decodeStructured[hub.AgentInstance](t, callTool(t, client, httpServer.URL, issued.Value, sessionID, "agent_register", map[string]any{
		"agent_id": secondaryAgentID, "name": "scoped reader", "capabilities": map[string]bool{"shell.exec": true}, "slot_capacity": 1,
		"permissions": []string{"workflow.read", "task.read", "task.list"}, "idempotency_key": "surface-secondary-agent",
	}))
	if secondary.ID == "" {
		t.Fatal("agent_register returned an empty instance ID")
	}
	agents := decodeStructured[[]hub.AgentInfo](t, callTool(t, client, httpServer.URL, issued.Value, sessionID, "agent_list", map[string]any{}))
	foundSecondary := false
	for _, item := range agents {
		if item.ID == secondaryAgentID {
			foundSecondary = true
		}
	}
	if !foundSecondary {
		t.Fatalf("agent_list omitted the newly registered agent %s", secondaryAgentID)
	}
	childToken := decodeStructured[hub.IssuedPAT](t, callTool(t, client, httpServer.URL, issued.Value, sessionID, "token_create", map[string]any{
		"agent_id": secondaryAgentID, "scopes": []string{"workflow.read"}, "idempotency_key": "surface-child-token",
	}))
	if childToken.ID == "" || childToken.Value == "" {
		t.Fatal("token_create did not return a one-time child credential")
	}
	tokens := decodeStructured[[]hub.TokenInfo](t, callTool(t, client, httpServer.URL, issued.Value, sessionID, "token_list", map[string]any{"include_revoked": false}))
	foundChild := false
	for _, token := range tokens {
		if token.ID == childToken.ID && token.AgentID == secondaryAgentID && len(token.Scopes) == 1 && token.Scopes[0] == "workflow.read" {
			foundChild = true
		}
	}
	if !foundChild {
		t.Fatal("token_list did not return child token metadata")
	}

	grant := decodeStructured[hub.GrantInfo](t, callTool(t, client, httpServer.URL, issued.Value, sessionID, "grant_create", map[string]any{
		"project_id": projectID, "agent_id": secondaryAgentID, "actions": []string{"task.read", "task.list"}, "idempotency_key": "surface-grant",
	}))
	grants := decodeStructured[[]hub.GrantInfo](t, callTool(t, client, httpServer.URL, issued.Value, sessionID, "grant_list", map[string]any{"project_id": projectID}))
	if grant.ID == "" || len(grants) == 0 {
		t.Fatalf("grant management did not list the created grant: grant=%+v grants=%+v", grant, grants)
	}
	revokedGrant := decodeStructured[hub.GrantInfo](t, callTool(t, client, httpServer.URL, issued.Value, sessionID, "grant_revoke", map[string]any{
		"grant_id": grant.ID, "expected_version": grant.Version,
	}))
	if revokedGrant.Status != "revoked" {
		t.Fatalf("grant_revoke status = %q", revokedGrant.Status)
	}
	if revoke := callTool(t, client, httpServer.URL, issued.Value, sessionID, "token_revoke", map[string]any{"token_id": childToken.ID}); revoke.IsError {
		t.Fatalf("token_revoke failed: %+v", revoke)
	}
	allTokens := decodeStructured[[]hub.TokenInfo](t, callTool(t, client, httpServer.URL, issued.Value, sessionID, "token_list", map[string]any{"include_revoked": true}))
	for _, token := range allTokens {
		if token.ID == childToken.ID {
			if token.RevokedAt == nil {
				t.Fatal("token_list omitted the revoked timestamp")
			}
			return
		}
	}
	t.Fatal("token_list with include_revoked did not return child token metadata")
}

func TestMCPDynamicScopeListAndRevocationClosesSSE(t *testing.T) {
	service, _ := openMCPFixture(t)
	ctx, cancel := context.WithTimeout(t.Context(), 12*time.Second)
	defer cancel()
	owner, agent := mustID(t), mustID(t)
	issued, err := service.IssuePAT(ctx, owner, agent, nil)
	if err != nil {
		t.Fatal(err)
	}
	mcpServer := New(context.Background(), service)
	httpServer := httptest.NewServer(mcpServer)
	defer httpServer.Close()
	client := httpServer.Client()
	sessionID := initializeClient(t, client, httpServer.URL, issued.Value)
	streamCtx, stop := context.WithTimeout(t.Context(), 6*time.Second)
	defer stop()
	request, err := http.NewRequestWithContext(streamCtx, http.MethodGet, httpServer.URL+endpointPath, nil)
	if err != nil {
		t.Fatal(err)
	}
	request.Header.Set("Authorization", "Bearer "+issued.Value)
	request.Header.Set("Mcp-Session-Id", sessionID)
	request.Header.Set("Accept", "text/event-stream")
	response, err := client.Do(request)
	if err != nil {
		t.Fatal(err)
	}
	if response.StatusCode != http.StatusOK {
		_ = response.Body.Close()
		t.Fatalf("SSE status = %d", response.StatusCode)
	}
	principal, err := service.Authenticate(ctx, issued.Value)
	if err != nil {
		_ = response.Body.Close()
		t.Fatal(err)
	}
	_, err = service.RegisterAgentFor(ctx, principal, agent, hub.AgentCard{Name: "scope change", Capabilities: map[string]bool{"shell.exec": true}}, []string{"workflow.read"})
	if err != nil {
		_ = response.Body.Close()
		t.Fatal(err)
	}
	reader := bufio.NewReader(response.Body)
	foundListChanged := false
	for !foundListChanged {
		line, err := reader.ReadString('\n')
		if err != nil {
			_ = response.Body.Close()
			t.Fatalf("read list_changed notification: %v", err)
		}
		if strings.Contains(line, "notifications/tools/list_changed") {
			foundListChanged = true
		}
	}
	tools := listTools(t, client, httpServer.URL, issued.Value, sessionID)
	if len(tools) != 2 || tools[0].Name != "workflow_get" && tools[1].Name != "workflow_get" {
		_ = response.Body.Close()
		t.Fatalf("tools were not narrowed to workflow read: %+v", tools)
	}
	staleCall := callTool(t, client, httpServer.URL, issued.Value, sessionID, "workflow_create", map[string]any{
		"project_id": mustID(t), "name": "must be denied", "command": []string{"echo"}, "idempotency_key": "stale-tool",
	})
	if !staleCall.IsError {
		_ = response.Body.Close()
		t.Fatal("stale cached tool call passed server-side authorization")
	}
	if err := service.RevokeToken(ctx, principal, issued.ID); err != nil {
		_ = response.Body.Close()
		t.Fatal(err)
	}
	finished := make(chan error, 1)
	go func() { _, err := io.Copy(io.Discard, response.Body); finished <- err }()
	select {
	case <-finished:
	case <-time.After(2 * time.Second):
		_ = response.Body.Close()
		t.Fatal("MCP SSE stream did not close after token revocation")
	}
	_ = response.Body.Close()
	post := postRPC(t, client, httpServer.URL, issued.Value, sessionID, map[string]any{"jsonrpc": "2.0", "id": 9, "method": "tools/list", "params": map[string]any{}})
	if post.StatusCode != http.StatusUnauthorized {
		_ = post.Body.Close()
		t.Fatalf("request after token revocation returned %d", post.StatusCode)
	}
	_ = post.Body.Close()
}

func TestMCPAttemptQuestionAndFailureBindings(t *testing.T) {
	service, db := openMCPFixture(t)
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	owner, agent := mustID(t), mustID(t)
	issued, err := service.IssuePAT(ctx, owner, agent, nil)
	if err != nil {
		t.Fatal(err)
	}
	mcpServer := New(context.Background(), service)
	httpServer := httptest.NewServer(mcpServer)
	defer httpServer.Close()
	client := httpServer.Client()
	firstSessionID := initializeClient(t, client, httpServer.URL, issued.Value)
	projectID := mustID(t)
	workflow := decodeStructured[hub.Workflow](t, callTool(t, client, httpServer.URL, issued.Value, firstSessionID, "workflow_create", map[string]any{
		"project_id": projectID, "name": "failure binding", "command": []string{"echo", "fail"}, "idempotency_key": "failure-workflow-once",
	}))
	instance := decodeStructured[hub.AgentInstance](t, callTool(t, client, httpServer.URL, issued.Value, firstSessionID, "agent_register", map[string]any{
		"name": "failure worker", "capabilities": map[string]bool{"shell.exec": true}, "slot_capacity": 1, "idempotency_key": "failure-agent-once",
	}))
	claimed := decodeStructured[hub.ClaimedTask](t, callTool(t, client, httpServer.URL, issued.Value, firstSessionID, "task_claim", map[string]any{
		"workflow_id": workflow.ID, "task_id": workflow.FinalTaskID, "instance_id": instance.ID, "instance_generation": instance.Generation,
	}))
	callTool(t, client, httpServer.URL, issued.Value, firstSessionID, "task_start", map[string]any{
		"task_id": claimed.TaskID, "lease_id": claimed.LeaseID, "attempt_id": claimed.AttemptID, "fence": claimed.Fence, "idempotency_key": "failure-start-once",
	})
	blockArgs := map[string]any{"task_id": claimed.TaskID, "lease_id": claimed.LeaseID, "attempt_id": claimed.AttemptID, "fence": claimed.Fence, "message": "need supervisor input", "idempotency_key": "block-once"}
	block := decodeStructured[hub.TaskQuestion](t, callTool(t, client, httpServer.URL, issued.Value, firstSessionID, "task_block", blockArgs))
	replayedBlock := decodeStructured[hub.TaskQuestion](t, callTool(t, client, httpServer.URL, issued.Value, firstSessionID, "task_block", blockArgs))
	if replayedBlock.ID != block.ID {
		t.Fatal("task_block retry created a second question")
	}
	clarifyArgs := map[string]any{"task_id": claimed.TaskID, "lease_id": claimed.LeaseID, "attempt_id": claimed.AttemptID, "fence": claimed.Fence, "message": "clarify acceptance", "idempotency_key": "clarify-once"}
	clarification := decodeStructured[hub.TaskQuestion](t, callTool(t, client, httpServer.URL, issued.Value, firstSessionID, "task_clarify", clarifyArgs))
	if clarification.Kind != "clarify" {
		t.Fatalf("task_clarify kind = %q", clarification.Kind)
	}
	var beforeAttemptStatus, beforeTaskStatus string
	var beforeFailureCount int
	if err := db.QueryRowContext(ctx, `SELECT status FROM attempts WHERE owner_id=$1 AND attempt_id=$2`, owner, claimed.AttemptID).Scan(&beforeAttemptStatus); err != nil {
		t.Fatal(err)
	}
	if err := db.QueryRowContext(ctx, `SELECT status,execution_failure_count FROM tasks WHERE owner_id=$1 AND task_id=$2`, owner, claimed.TaskID).Scan(&beforeTaskStatus, &beforeFailureCount); err != nil {
		t.Fatal(err)
	}
	failArgs := map[string]any{"task_id": claimed.TaskID, "lease_id": claimed.LeaseID, "attempt_id": claimed.AttemptID, "fence": claimed.Fence, "message": "command exited unsuccessfully", "idempotency_key": "fail-once"}
	failure := decodeStructured[hub.TaskQuestion](t, callTool(t, client, httpServer.URL, issued.Value, firstSessionID, "task_fail", failArgs))
	if failure.Kind != "failure" || failure.AttemptID != claimed.AttemptID || failure.Fence != claimed.Fence {
		t.Fatalf("task_fail response did not retain attempt binding: %+v", failure)
	}
	var attemptStatus, taskStatus string
	var failureCount, questions int
	if err := db.QueryRowContext(ctx, `SELECT status FROM attempts WHERE owner_id=$1 AND attempt_id=$2`, owner, claimed.AttemptID).Scan(&attemptStatus); err != nil {
		t.Fatal(err)
	}
	if err := db.QueryRowContext(ctx, `SELECT status,execution_failure_count FROM tasks WHERE owner_id=$1 AND task_id=$2`, owner, claimed.TaskID).Scan(&taskStatus, &failureCount); err != nil {
		t.Fatal(err)
	}
	if err := db.QueryRowContext(ctx, `SELECT count(*) FROM task_questions WHERE owner_id=$1 AND task_id=$2`, owner, claimed.TaskID).Scan(&questions); err != nil {
		t.Fatal(err)
	}
	if attemptStatus != beforeAttemptStatus || taskStatus != beforeTaskStatus || failureCount != beforeFailureCount || questions != 3 {
		t.Fatalf("failure report changed kernel state: attempt=%s (before %s) task=%s (before %s) failures=%d (before %d) questions=%d", attemptStatus, beforeAttemptStatus, taskStatus, beforeTaskStatus, failureCount, beforeFailureCount, questions)
	}
	secondSessionID := initializeClient(t, client, httpServer.URL, issued.Value)
	replayedFailure := decodeStructured[hub.TaskQuestion](t, callTool(t, client, httpServer.URL, issued.Value, secondSessionID, "task_fail", failArgs))
	if replayedFailure.ID != failure.ID {
		t.Fatal("task_fail retry changed the persisted failure report")
	}
	if err := db.QueryRowContext(ctx, `SELECT execution_failure_count FROM tasks WHERE owner_id=$1 AND task_id=$2`, owner, claimed.TaskID).Scan(&failureCount); err != nil {
		t.Fatal(err)
	}
	if failureCount != beforeFailureCount {
		t.Fatalf("idempotent task_fail retry changed kernel failure count from %d to %d", beforeFailureCount, failureCount)
	}
}

func initializeClient(t *testing.T, client *http.Client, endpoint, pat string) string {
	t.Helper()
	requestBody := map[string]any{"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": map[string]any{
		"protocolVersion": protocolVersion, "capabilities": map[string]any{}, "clientInfo": map[string]any{"name": "test", "version": "1"},
	}}
	response := postRPC(t, client, endpoint, pat, "", requestBody)
	defer func() { _ = response.Body.Close() }()
	if response.StatusCode != http.StatusOK {
		t.Fatalf("initialize status = %d", response.StatusCode)
	}
	var payload testRPCResponse
	if err := json.NewDecoder(response.Body).Decode(&payload); err != nil {
		t.Fatal(err)
	}
	if payload.Error != nil {
		t.Fatalf("initialize JSON-RPC error: %+v", payload.Error)
	}
	if !strings.Contains(string(payload.Result), initializeInstructions) {
		t.Fatalf("initialize response omitted safety instructions: %s", payload.Result)
	}
	id := response.Header.Get("Mcp-Session-Id")
	if id == "" {
		t.Fatal("initialize omitted Mcp-Session-Id")
	}
	return id
}

func callTool(t *testing.T, client *http.Client, endpoint, pat, sessionID, name string, arguments any) testToolResult {
	t.Helper()
	response := postRPC(t, client, endpoint, pat, sessionID, map[string]any{"jsonrpc": "2.0", "id": 2, "method": "tools/call", "params": map[string]any{"name": name, "arguments": arguments}})
	defer func() { _ = response.Body.Close() }()
	if response.StatusCode != http.StatusOK {
		t.Fatalf("tool %s HTTP status = %d", name, response.StatusCode)
	}
	var rpc testRPCResponse
	if err := json.NewDecoder(response.Body).Decode(&rpc); err != nil {
		t.Fatalf("decode tool %s: %v", name, err)
	}
	if rpc.Error != nil {
		t.Fatalf("tool %s JSON-RPC error: %+v", name, rpc.Error)
	}
	var result testToolResult
	if err := json.Unmarshal(rpc.Result, &result); err != nil {
		t.Fatalf("decode tool %s result: %v", name, err)
	}
	return result
}

func listTools(t *testing.T, client *http.Client, endpoint, pat, sessionID string) []toolDefinition {
	t.Helper()
	response := postRPC(t, client, endpoint, pat, sessionID, map[string]any{"jsonrpc": "2.0", "id": 3, "method": "tools/list", "params": map[string]any{}})
	defer func() { _ = response.Body.Close() }()
	if response.StatusCode != http.StatusOK {
		t.Fatalf("tools/list HTTP status = %d", response.StatusCode)
	}
	var rpc testRPCResponse
	if err := json.NewDecoder(response.Body).Decode(&rpc); err != nil {
		t.Fatalf("decode tools/list: %v", err)
	}
	if rpc.Error != nil {
		t.Fatalf("tools/list JSON-RPC error: %+v", rpc.Error)
	}
	var result toolListResult
	if err := json.Unmarshal(rpc.Result, &result); err != nil {
		t.Fatalf("decode tools/list result: %v", err)
	}
	return result.Tools
}

func postRPC(t *testing.T, client *http.Client, endpoint, pat, sessionID string, payload any) *http.Response {
	t.Helper()
	encoded, err := json.Marshal(payload)
	if err != nil {
		t.Fatal(err)
	}
	request, err := http.NewRequest(http.MethodPost, endpoint, strings.NewReader(string(encoded)))
	if err != nil {
		t.Fatal(err)
	}
	request.Header.Set("Authorization", "Bearer "+pat)
	request.Header.Set("Content-Type", "application/json")
	request.Header.Set("Accept", "application/json, text/event-stream")
	if sessionID != "" {
		request.Header.Set("Mcp-Session-Id", sessionID)
	}
	response, err := client.Do(request)
	if err != nil {
		t.Fatal(err)
	}
	return response
}

func decodeStructured[T any](t *testing.T, result testToolResult) T {
	t.Helper()
	var value T
	if result.IsError {
		t.Fatalf("MCP tool returned error: %+v", result.Content)
	}
	if err := json.Unmarshal(result.Structured, &value); err != nil {
		t.Fatalf("decode structured tool result: %v (%s)", err, result.Structured)
	}
	return value
}

func mustID(t *testing.T) model.ID {
	t.Helper()
	id, err := model.NewID()
	if err != nil {
		t.Fatal(err)
	}
	return id
}
