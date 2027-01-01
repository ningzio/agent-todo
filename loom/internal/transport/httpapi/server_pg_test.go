//go:build pg

package httpapi

import (
	"bufio"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	_ "github.com/jackc/pgx/v5/stdlib"
	"github.com/ningzio/agent-todo/loom/internal/blobstore"
	"github.com/ningzio/agent-todo/loom/internal/hub"
	"github.com/ningzio/agent-todo/loom/model"
)

func openHTTPFixture(t *testing.T) (*hub.Service, *sql.DB) {
	t.Helper()
	dsn := os.Getenv("LOOM_PG_FIXTURE_DSN")
	if dsn == "" {
		t.Skip("LOOM_PG_FIXTURE_DSN is required for HTTP PostgreSQL integration tests")
	}
	db, err := sql.Open("pgx", dsn)
	if err != nil {
		t.Fatal(err)
	}
	db.SetMaxOpenConns(12)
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

func TestHTTPAuthOwnerIsolationAndRevocation(t *testing.T) {
	service, _ := openHTTPFixture(t)
	ownerA, agentA := mustIdentity(t)
	ownerB, agentB := mustIdentity(t)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	patA, err := service.IssuePAT(ctx, ownerA, agentA, nil)
	if err != nil {
		t.Fatal(err)
	}
	patB, err := service.IssuePAT(ctx, ownerB, agentB, nil)
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(New(service))
	defer server.Close()
	client := server.Client()

	response, err := client.Get(server.URL + "/healthz")
	if err != nil || response.StatusCode != http.StatusOK {
		t.Fatalf("health status = %v, %v", responseStatus(response), err)
	}
	_ = response.Body.Close()
	workflowID := mustModelID(t)
	if status := doHTTPJSON(t, client, http.MethodGet, server.URL+"/v1/workflows/"+string(workflowID), "", nil, nil); status != http.StatusUnauthorized {
		t.Fatalf("request without PAT status = %d", status)
	}
	if status := doHTTPJSON(t, client, http.MethodGet, server.URL+"/v1/workflows/"+string(workflowID), "wrong-pat", nil, nil); status != http.StatusUnauthorized {
		t.Fatalf("request with incorrect PAT status = %d", status)
	}
	projectID := mustModelID(t)
	var workflow hub.Workflow
	status := doHTTPJSON(t, client, http.MethodPost, server.URL+"/v1/workflows", patA.Value, hub.WorkflowRequest{
		ProjectID: projectID, Name: "ownership check", Command: []string{"echo", "owner-a"},
	}, &workflow)
	if status != http.StatusCreated {
		t.Fatalf("create Workflow status = %d", status)
	}
	if status := doHTTPJSON(t, client, http.MethodGet, server.URL+"/v1/workflows/"+string(workflow.ID), patA.Value, nil, nil); status != http.StatusOK {
		t.Fatalf("owner Workflow read status = %d", status)
	}
	if status := doHTTPJSON(t, client, http.MethodGet, server.URL+"/v1/workflows/"+string(workflow.ID), patB.Value, nil, nil); status != http.StatusNotFound {
		t.Fatalf("cross-owner Workflow read status = %d", status)
	}
	if status := doHTTPJSON(t, client, http.MethodPost, server.URL+"/v1/tokens/revoke", patA.Value, nil, nil); status != http.StatusOK {
		t.Fatalf("PAT revoke status = %d", status)
	}
	if status := doHTTPJSON(t, client, http.MethodGet, server.URL+"/v1/workflows/"+string(workflow.ID), patA.Value, nil, nil); status != http.StatusUnauthorized {
		t.Fatalf("revoked PAT status = %d", status)
	}
}

func TestWorkflowCancellationIsExposedThroughHTTP(t *testing.T) {
	service, _ := openHTTPFixture(t)
	owner, agent := mustIdentity(t)
	projectID := mustModelID(t)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	issued, err := service.IssuePAT(ctx, owner, agent, nil)
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(New(service))
	defer server.Close()
	client := server.Client()
	var instance hub.AgentInstance
	status := doHTTPJSON(t, client, http.MethodPost, server.URL+"/v1/agents/register", issued.Value, hub.AgentCard{
		Name: "workflow cancellation", Capabilities: map[string]bool{"shell.exec": true}, SlotCapacity: 1,
	}, &instance)
	if status != http.StatusCreated {
		t.Fatalf("Agent Card registration status = %d", status)
	}
	var workflow hub.Workflow
	status = doHTTPJSON(t, client, http.MethodPost, server.URL+"/v1/workflows", issued.Value, hub.WorkflowRequest{
		ProjectID: projectID, Name: "cancel over HTTP", Command: []string{"echo", "cancel"},
	}, &workflow)
	if status != http.StatusCreated {
		t.Fatalf("Workflow creation status = %d", status)
	}
	status = doHTTPJSON(t, client, http.MethodDelete, server.URL+"/v1/workflows/"+string(workflow.ID), issued.Value, map[string]any{
		"instance_id": instance.ID, "instance_generation": instance.Generation,
	}, nil)
	if status != http.StatusOK {
		t.Fatalf("Workflow cancellation status = %d", status)
	}
	var actual hub.Workflow
	status = doHTTPJSON(t, client, http.MethodGet, server.URL+"/v1/workflows/"+string(workflow.ID), issued.Value, nil, &actual)
	if status != http.StatusOK || actual.Status != "cancelled" || actual.TaskStatus != "cancelled" {
		t.Fatalf("cancelled Workflow query status=%d workflow=%q task=%q", status, actual.Status, actual.TaskStatus)
	}
}

func TestWakeupStreamClosesAfterPATRevocation(t *testing.T) {
	service, _ := openHTTPFixture(t)
	owner, agent := mustIdentity(t)
	projectID := mustModelID(t)
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
	defer cancel()
	issued, err := service.IssuePAT(ctx, owner, agent, nil)
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(New(service))
	defer server.Close()
	client := server.Client()
	var instance hub.AgentInstance
	if status := doHTTPJSON(t, client, http.MethodPost, server.URL+"/v1/agents/register", issued.Value, hub.AgentCard{
		Name: "revocation stream", Capabilities: map[string]bool{"shell.exec": true}, SlotCapacity: 1,
	}, &instance); status != http.StatusCreated {
		t.Fatalf("Agent Card registration status = %d", status)
	}
	if status := doHTTPJSON(t, client, http.MethodPost, server.URL+"/v1/subscriptions", issued.Value, map[string]any{
		"operation": "subscribe", "project_id": projectID, "instance_id": instance.ID,
	}, nil); status != http.StatusOK {
		t.Fatalf("subscription status = %d", status)
	}
	streamCtx, stopStream := context.WithTimeout(t.Context(), 5*time.Second)
	defer stopStream()
	endpoint := server.URL + "/v1/agents/wakeups?project_id=" + url.QueryEscape(string(projectID)) + "&instance_id=" + url.QueryEscape(string(instance.ID))
	request, err := http.NewRequestWithContext(streamCtx, http.MethodGet, endpoint, nil)
	if err != nil {
		t.Fatal(err)
	}
	request.Header.Set("Authorization", "Bearer "+issued.Value)
	response, err := client.Do(request)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = response.Body.Close() }()
	if response.StatusCode != http.StatusOK {
		t.Fatalf("wake-up stream status = %d", response.StatusCode)
	}
	if status := doHTTPJSON(t, client, http.MethodPost, server.URL+"/v1/tokens/revoke", issued.Value, nil, nil); status != http.StatusOK {
		t.Fatalf("PAT revoke status = %d", status)
	}
	finished := make(chan error, 1)
	go func() {
		_, err := io.Copy(io.Discard, response.Body)
		finished <- err
	}()
	select {
	case err := <-finished:
		if err != nil && !errors.Is(err, context.Canceled) {
			t.Fatalf("read revoked wake-up stream: %v", err)
		}
	case <-time.After(1500 * time.Millisecond):
		t.Fatal("wake-up stream continued after PAT revocation")
	}
}

func TestWakeupStreamIsBoundToTheRevokedCredential(t *testing.T) {
	service, _ := openHTTPFixture(t)
	owner, agent := mustIdentity(t)
	projectID := mustModelID(t)
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
	defer cancel()
	patA, err := service.IssuePAT(ctx, owner, agent, nil)
	if err != nil {
		t.Fatal(err)
	}
	patB, err := service.IssuePAT(ctx, owner, agent, nil)
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(New(service))
	defer server.Close()
	client := server.Client()
	var instance hub.AgentInstance
	if status := doHTTPJSON(t, client, http.MethodPost, server.URL+"/v1/agents/register", patA.Value, hub.AgentCard{
		Name: "credential-bound wakeups", Capabilities: map[string]bool{"shell.exec": true}, SlotCapacity: 1,
	}, &instance); status != http.StatusCreated {
		t.Fatalf("Agent Card registration status = %d", status)
	}
	for label, pat := range map[string]string{"A": patA.Value, "B": patB.Value} {
		if status := doHTTPJSON(t, client, http.MethodPost, server.URL+"/v1/subscriptions", pat, map[string]any{
			"operation": "subscribe", "project_id": projectID, "instance_id": instance.ID,
		}, nil); status != http.StatusOK {
			t.Fatalf("credential %s subscription status = %d", label, status)
		}
	}
	endpoint := server.URL + "/v1/agents/wakeups?project_id=" + url.QueryEscape(string(projectID)) + "&instance_id=" + url.QueryEscape(string(instance.ID))
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		t.Fatal(err)
	}
	request.Header.Set("Authorization", "Bearer "+patA.Value)
	response, err := client.Do(request)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = response.Body.Close() }()
	if response.StatusCode != http.StatusOK {
		t.Fatalf("credential A wake-up stream status = %d", response.StatusCode)
	}
	stream := make(chan struct {
		body string
		err  error
	}, 1)
	go func() {
		body, err := io.ReadAll(response.Body)
		stream <- struct {
			body string
			err  error
		}{string(body), err}
	}()
	if status := doHTTPJSON(t, client, http.MethodPost, server.URL+"/v1/tokens/revoke", patA.Value, nil, nil); status != http.StatusOK {
		t.Fatalf("credential A revoke status = %d", status)
	}
	if status := doHTTPJSON(t, client, http.MethodGet, server.URL+"/v1/workflows/"+string(mustModelID(t)), patA.Value, nil, nil); status != http.StatusUnauthorized {
		t.Fatalf("credential A request after revoke status = %d", status)
	}
	var workflow hub.Workflow
	if status := doHTTPJSON(t, client, http.MethodPost, server.URL+"/v1/workflows", patB.Value, hub.WorkflowRequest{
		ProjectID: projectID, Name: "credential B workflow", Command: []string{"echo", "credential-b"},
	}, &workflow); status != http.StatusCreated {
		t.Fatalf("credential B Workflow create status = %d", status)
	}
	select {
	case result := <-stream:
		if result.err != nil && !errors.Is(result.err, context.Canceled) {
			t.Fatalf("read credential A wake-up stream: %v", result.err)
		}
		if strings.Contains(result.body, string(workflow.ID)) || strings.Contains(result.body, "task-ready") {
			t.Fatalf("revoked credential A received credential B wake-up: %q", result.body)
		}
	case <-time.After(1500 * time.Millisecond):
		t.Fatal("credential A wake-up stream remained open using credential B's subscription")
	}
}

func TestCommittedRenewalRecoveryRequiresCurrentCredentialBinding(t *testing.T) {
	service, _ := openHTTPFixture(t)
	ownerA, agentA := mustIdentity(t)
	ownerB, agentB := mustIdentity(t)
	projectID := mustModelID(t)
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
	defer cancel()
	patA, err := service.IssuePAT(ctx, ownerA, agentA, nil)
	if err != nil {
		t.Fatal(err)
	}
	patA2, err := service.IssuePAT(ctx, ownerA, agentA, nil)
	if err != nil {
		t.Fatal(err)
	}
	patB, err := service.IssuePAT(ctx, ownerB, agentB, nil)
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(New(service))
	defer server.Close()
	client := server.Client()
	var instance hub.AgentInstance
	if status := doHTTPJSON(t, client, http.MethodPost, server.URL+"/v1/agents/register", patA.Value, hub.AgentCard{
		Name: "renewal replay credential binding", Capabilities: map[string]bool{"shell.exec": true}, SlotCapacity: 1,
	}, &instance); status != http.StatusCreated {
		t.Fatalf("Agent Card registration status = %d", status)
	}
	type subscriptionResponse struct {
		ID       model.ID `json:"subscription_id"`
		Revision int64    `json:"revision"`
		Target   string   `json:"target"`
	}
	var initialA, initialA2 subscriptionResponse
	for _, entry := range []struct {
		pat    string
		result *subscriptionResponse
	}{{patA.Value, &initialA}, {patA2.Value, &initialA2}} {
		if status := doHTTPJSON(t, client, http.MethodPost, server.URL+"/v1/subscriptions", entry.pat, map[string]any{
			"operation": "subscribe", "project_id": projectID, "instance_id": instance.ID,
		}, entry.result); status != http.StatusOK {
			t.Fatalf("credential subscription status = %d", status)
		}
	}
	if initialA.ID == "" || initialA2.ID == "" || initialA.ID == initialA2.ID {
		t.Fatalf("credentials did not get separate bindings: A=%+v A2=%+v", initialA, initialA2)
	}
	var committed subscriptionResponse
	if status := doHTTPJSON(t, client, http.MethodPost, server.URL+"/v1/subscriptions", patA.Value, map[string]any{
		"operation": "renew", "project_id": projectID, "instance_id": instance.ID,
		"subscription_id": initialA.ID, "revision": initialA.Revision,
	}, &committed); status != http.StatusOK {
		t.Fatalf("credential A renewal status = %d", status)
	}
	if committed.ID != initialA.ID || committed.Revision != initialA.Revision+1 {
		t.Fatalf("committed renewal response = %+v, initial=%+v", committed, initialA)
	}
	lookup := func(value string, project, target model.ID, wantStatus int, want subscriptionResponse) {
		t.Helper()
		var got subscriptionResponse
		status := doHTTPJSON(t, client, http.MethodPost, server.URL+"/v1/subscriptions", value, map[string]any{
			"operation": "current", "project_id": project, "instance_id": target,
		}, &got)
		if status != wantStatus || got != want {
			t.Fatalf("current binding status=%d got=%+v, want %d %+v", status, got, wantStatus, want)
		}
	}
	lookup(patA.Value, projectID, instance.ID, http.StatusOK, committed)
	lookup(patA2.Value, projectID, instance.ID, http.StatusOK, initialA2)
	lookup(patB.Value, projectID, instance.ID, http.StatusForbidden, subscriptionResponse{})
	lookup(patA.Value, mustModelID(t), instance.ID, http.StatusForbidden, subscriptionResponse{})
	lookup(patA.Value, projectID, mustModelID(t), http.StatusNotFound, subscriptionResponse{})
	lookup("", projectID, instance.ID, http.StatusUnauthorized, subscriptionResponse{})
	stale := func(value, op string, want int) {
		t.Helper()
		status := doHTTPJSON(t, client, http.MethodPost, server.URL+"/v1/subscriptions", value, map[string]any{
			"operation": op, "project_id": projectID, "instance_id": instance.ID,
			"subscription_id": initialA.ID, "revision": initialA.Revision,
		}, nil)
		if status != want {
			t.Fatalf("stale %s status=%d, want %d", op, status, want)
		}
	}
	stale(patA.Value, "renew", http.StatusConflict)
	stale(patA2.Value, "renew", http.StatusConflict)
	stale(patB.Value, "renew", http.StatusNotFound)
	stale(patA2.Value, "current", http.StatusBadRequest)
	lookup(patA.Value, projectID, instance.ID, http.StatusOK, committed)
	if status := doHTTPJSON(t, client, http.MethodPost, server.URL+"/v1/tokens/revoke", patA.Value, nil, nil); status != http.StatusOK {
		t.Fatalf("credential A revoke status = %d", status)
	}
	stale(patA.Value, "renew", http.StatusUnauthorized)
	lookup(patA.Value, projectID, instance.ID, http.StatusUnauthorized, subscriptionResponse{})
	lookup(patA2.Value, projectID, instance.ID, http.StatusOK, initialA2)
}

func TestAgentLifecycleHeartbeatAndDeregisterHTTP(t *testing.T) {
	service, db := openHTTPFixture(t)
	owner, agent := mustIdentity(t)
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
	defer cancel()
	issued, err := service.IssuePAT(ctx, owner, agent, nil)
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(New(service))
	defer server.Close()
	client := server.Client()
	var instance hub.AgentInstance
	if status := doHTTPJSON(t, client, http.MethodPost, server.URL+"/v1/agents/register", issued.Value, hub.AgentCard{
		Name: "lifecycle integration", Skills: []string{"shell.exec"}, Capabilities: map[string]bool{"shell.exec": true}, SlotCapacity: 1,
	}, &instance); status != http.StatusCreated {
		t.Fatalf("Agent Card registration status = %d", status)
	}
	if _, err := db.ExecContext(ctx, `UPDATE agent_instances SET expires_at=clock_timestamp()-interval '1 second'
WHERE owner_id=$1 AND agent_id=$2 AND instance_id=$3 AND generation=$4`, owner, agent, instance.ID, instance.Generation); err != nil {
		t.Fatal(err)
	}
	if status := doHTTPJSON(t, client, http.MethodPost, server.URL+"/v1/agents/heartbeat", issued.Value, map[string]any{
		"instance_id": instance.ID, "instance_generation": instance.Generation,
	}, nil); status != http.StatusOK {
		t.Fatalf("Agent heartbeat status = %d", status)
	}
	var healthyLease bool
	if err := db.QueryRowContext(ctx, `SELECT expires_at>clock_timestamp() FROM agent_instances
WHERE owner_id=$1 AND agent_id=$2 AND instance_id=$3 AND generation=$4`, owner, agent, instance.ID, instance.Generation).Scan(&healthyLease); err != nil || !healthyLease {
		t.Fatalf("heartbeat did not renew the active instance: renewed=%v err=%v", healthyLease, err)
	}
	if status := doHTTPJSON(t, client, http.MethodPost, server.URL+"/v1/agents/deregister", issued.Value, map[string]any{
		"instance_id": instance.ID, "instance_generation": instance.Generation,
	}, nil); status != http.StatusOK {
		t.Fatalf("Agent deregistration status = %d", status)
	}
	var instanceStatus string
	if err := db.QueryRowContext(ctx, `SELECT status FROM agent_instances WHERE owner_id=$1 AND agent_id=$2 AND instance_id=$3`, owner, agent, instance.ID).Scan(&instanceStatus); err != nil || instanceStatus != "revoked" {
		t.Fatalf("deregistered instance status = %q, %v", instanceStatus, err)
	}
	if status := doHTTPJSON(t, client, http.MethodPost, server.URL+"/v1/agents/heartbeat", issued.Value, map[string]any{
		"instance_id": instance.ID, "instance_generation": instance.Generation,
	}, nil); status != http.StatusNotFound {
		t.Fatalf("heartbeat after deregistration status = %d", status)
	}
}

func TestTaskEventStreamResumesAfterLastEventID(t *testing.T) {
	service, _ := openHTTPFixture(t)
	owner, agent := mustIdentity(t)
	projectID := mustModelID(t)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	issued, err := service.IssuePAT(ctx, owner, agent, nil)
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(New(service))
	defer server.Close()
	client := server.Client()
	var instance hub.AgentInstance
	status := doHTTPJSON(t, client, http.MethodPost, server.URL+"/v1/agents/register", issued.Value, hub.AgentCard{
		Name: "SSE integration", Capabilities: map[string]bool{"shell.exec": true}, SlotCapacity: 1,
	}, &instance)
	if status != http.StatusCreated {
		t.Fatalf("Agent Card registration status = %d", status)
	}
	var workflow hub.Workflow
	status = doHTTPJSON(t, client, http.MethodPost, server.URL+"/v1/workflows", issued.Value, hub.WorkflowRequest{
		ProjectID: projectID, Name: "SSE continuation", Command: []string{"echo", "sse"}, RequiredCapabilities: []string{"shell.exec"},
	}, &workflow)
	if status != http.StatusCreated {
		t.Fatalf("Workflow creation status = %d", status)
	}
	var claimed hub.ClaimedTask
	status = doHTTPJSON(t, client, http.MethodPost, server.URL+"/v1/tasks/claim", issued.Value, hub.ClaimRequest{
		WorkflowID: workflow.ID, TaskID: workflow.FinalTaskID, InstanceID: instance.ID, Generation: instance.Generation,
	}, &claimed)
	if status != http.StatusOK {
		t.Fatalf("Task claim status = %d", status)
	}
	status = doHTTPJSON(t, client, http.MethodPost, server.URL+"/v1/tasks/start", issued.Value, hub.LeaseRequest{
		LeaseID: claimed.LeaseID, IdempotencyKey: "sse-start/" + string(claimed.AttemptID),
	}, nil)
	if status != http.StatusOK {
		t.Fatalf("Task start status = %d", status)
	}
	path := server.URL + "/v1/tasks/" + string(workflow.FinalTaskID) + "/events?instance_id=" + url.QueryEscape(string(instance.ID)) + "&instance_generation=" + strconv.FormatInt(instance.Generation, 10)
	first := readFirstSSEEvent(t, client, path, issued.Value, "")
	status = doHTTPJSON(t, client, http.MethodPost, server.URL+"/v1/tasks/progress", issued.Value, hub.LeaseRequest{
		LeaseID: claimed.LeaseID, IdempotencyKey: "sse-progress/" + string(claimed.AttemptID), Sequence: 1,
	}, nil)
	if status != http.StatusOK {
		t.Fatalf("Task progress status = %d", status)
	}
	second := readFirstSSEEvent(t, client, path, issued.Value, strconv.FormatInt(first.sequence, 10))
	if second.sequence <= first.sequence {
		t.Fatalf("resumed event sequence = %d, after sequence = %d", second.sequence, first.sequence)
	}
}

type sseEvent struct {
	sequence int64
	data     string
}

func readFirstSSEEvent(t *testing.T, client *http.Client, endpoint, pat, lastEventID string) sseEvent {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		t.Fatal(err)
	}
	request.Header.Set("Authorization", "Bearer "+pat)
	if lastEventID != "" {
		request.Header.Set("Last-Event-ID", lastEventID)
	}
	response, err := client.Do(request)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = response.Body.Close() }()
	if response.StatusCode != http.StatusOK {
		t.Fatalf("SSE response status = %d", response.StatusCode)
	}
	reader := bufio.NewReader(response.Body)
	var event sseEvent
	for {
		line, err := reader.ReadString('\n')
		if err != nil {
			t.Fatalf("read SSE event: %v", err)
		}
		line = strings.TrimSuffix(strings.TrimSuffix(line, "\n"), "\r")
		if line == "" && event.sequence > 0 {
			return event
		}
		if value, found := strings.CutPrefix(line, "id: "); found {
			event.sequence, err = strconv.ParseInt(value, 10, 64)
			if err != nil {
				t.Fatal(err)
			}
		}
		if value, found := strings.CutPrefix(line, "data: "); found {
			event.data = value
		}
	}
}

func mustIdentity(t *testing.T) (model.ID, model.ID) {
	t.Helper()
	owner, err := model.NewID()
	if err != nil {
		t.Fatal(err)
	}
	agent, err := model.NewID()
	if err != nil {
		t.Fatal(err)
	}
	return owner, agent
}

func doHTTPJSON(t *testing.T, client *http.Client, method, endpoint, pat string, input, output any) int {
	t.Helper()
	var body *strings.Reader
	if input == nil {
		body = strings.NewReader("")
	} else {
		encoded, err := json.Marshal(input)
		if err != nil {
			t.Fatal(err)
		}
		body = strings.NewReader(string(encoded))
	}
	request, err := http.NewRequest(method, endpoint, body)
	if err != nil {
		t.Fatal(err)
	}
	if pat != "" {
		request.Header.Set("Authorization", "Bearer "+pat)
	}
	if input != nil {
		request.Header.Set("Content-Type", "application/json")
	}
	response, err := client.Do(request)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = response.Body.Close() }()
	if output != nil && response.StatusCode >= 200 && response.StatusCode < 300 {
		if err := json.NewDecoder(response.Body).Decode(output); err != nil {
			t.Fatal(err)
		}
	} else if _, err := io.Copy(io.Discard, response.Body); err != nil {
		t.Fatal(err)
	}
	return response.StatusCode
}

func mustModelID(t *testing.T) model.ID {
	t.Helper()
	id, err := model.NewID()
	if err != nil {
		t.Fatal(err)
	}
	return id
}

func responseStatus(response *http.Response) any {
	if response == nil {
		return nil
	}
	return response.StatusCode
}

func TestStreamShutdownEndsAuthenticatedHandlers(t *testing.T) {
	service, _ := openHTTPFixture(t)
	owner, agent := mustIdentity(t)
	project := mustModelID(t)
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
	defer cancel()
	issued, err := service.IssuePAT(ctx, owner, agent, nil)
	if err != nil {
		t.Fatal(err)
	}
	shutdown, stop := context.WithCancel(ctx)
	api := NewWithStreamShutdown(shutdown, service)
	finished := make(chan string, 3)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		api.ServeHTTP(w, r)
		if r.Method == http.MethodGet || r.Method == http.MethodHead {
			finished <- r.Method + " " + r.URL.Path
		}
	}))
	defer server.Close()
	defer stop()
	client := server.Client()
	post := func(path string, body, result any, want int) {
		t.Helper()
		if status := doHTTPJSON(t, client, http.MethodPost, server.URL+path, issued.Value, body, result); status != want {
			t.Fatalf("%s status=%d, want %d", path, status, want)
		}
	}
	var instance hub.AgentInstance
	post("/v1/agents/register", hub.AgentCard{
		Name: "stream shutdown", Capabilities: map[string]bool{"shell.exec": true}, SlotCapacity: 1,
	}, &instance, http.StatusCreated)
	post("/v1/subscriptions", map[string]any{
		"operation": "subscribe", "project_id": project, "instance_id": instance.ID,
	}, nil, http.StatusOK)
	var workflow hub.Workflow
	post("/v1/workflows", hub.WorkflowRequest{
		ProjectID: project, Name: "stream shutdown", Command: []string{"echo", "done"}, RequiredCapabilities: []string{"shell.exec"},
	}, &workflow, http.StatusCreated)
	post("/v1/tasks/claim", hub.ClaimRequest{
		WorkflowID: workflow.ID, TaskID: workflow.FinalTaskID, InstanceID: instance.ID, Generation: instance.Generation,
	}, nil, http.StatusOK)

	wakeups := "/v1/agents/wakeups?project_id=" + string(project) + "&instance_id=" + string(instance.ID)
	events := "/v1/tasks/" + string(workflow.FinalTaskID) + "/events?instance_id=" + string(instance.ID) + "&instance_generation=" + strconv.FormatInt(instance.Generation, 10)
	requests := []struct{ method, path string }{{http.MethodGet, wakeups}, {http.MethodGet, events}, {http.MethodHead, wakeups}}
	for _, stream := range requests {
		request, err := http.NewRequestWithContext(ctx, stream.method, server.URL+stream.path, nil)
		if err != nil {
			t.Fatal(err)
		}
		request.Header.Set("Authorization", "Bearer "+issued.Value)
		response, err := client.Do(request)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = response.Body.Close() }()
		if response.StatusCode != http.StatusOK || response.Header.Get("Content-Type") != "text/event-stream" {
			t.Fatalf("stream did not open: %s %s", stream.method, response.Status)
		}
	}
	select {
	case path := <-finished:
		t.Fatalf("%s ended before shutdown", path)
	default:
	}
	stop()
	deadline := time.After(time.Second)
	for range requests {
		select {
		case path := <-finished:
			t.Logf("stream ended: %s", path)
		case <-deadline:
			t.Fatal("authenticated stream still running after shutdown")
		}
	}
}
