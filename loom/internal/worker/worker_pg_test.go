//go:build pg

package worker

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	_ "github.com/jackc/pgx/v5/stdlib"
	"github.com/ningzio/agent-todo/loom/internal/blobstore"
	"github.com/ningzio/agent-todo/loom/internal/hub"
	"github.com/ningzio/agent-todo/loom/internal/transport/httpapi"
	"github.com/ningzio/agent-todo/loom/model"
)

func TestCLIWorkerKilledLeaseExpiresAndAnotherWorkerCompletesTask(t *testing.T) {
	service, db, dataDirectory := openWorkerFixtureWithData(t)
	owner, agent, project := newWorkerIdentity(t)
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	issued, err := service.IssuePAT(ctx, owner, agent, nil)
	if err != nil {
		t.Fatal(err)
	}
	hubURL := startHubProcess(t, dataDirectory)
	cli := buildWorkerCLI(t)
	marker := filepath.Join(t.TempDir(), "first-worker-started")
	first := startCLIWorker(t, cli, hubURL, project, issued.Value, "worker-first")
	waitWorkerRegistered(t, db, owner, agent, 10*time.Second)
	client, err := NewClient(hubURL, issued.Value)
	if err != nil {
		t.Fatal(err)
	}
	var workflow hub.Workflow
	if err := client.JSON(ctx, http.MethodPost, "/v1/workflows", hub.WorkflowRequest{
		ProjectID: project, Name: "lease takeover", RequiredCapabilities: []string{"shell.exec"},
		Command:     []string{"sh", "-c", `if [ "$LOOM_FENCE" = "1" ]; then printf started > "$WORKER_MARKER"; sleep 120; else printf takeover; fi`},
		Environment: map[string]string{"WORKER_MARKER": marker},
	}, &workflow); err != nil {
		terminateWorker(t, first, true)
		t.Fatal(err)
	}
	waitForFile(t, marker, 10*time.Second)
	var leaseID model.ID
	if err := db.QueryRowContext(ctx, `SELECT active_lease_id FROM tasks WHERE owner_id=$1 AND task_id=$2`, owner, workflow.FinalTaskID).Scan(&leaseID); err != nil {
		terminateWorker(t, first, true)
		t.Fatal(err)
	}
	var oldAttemptID model.ID
	if err := db.QueryRowContext(ctx, `SELECT attempt_id FROM leases WHERE owner_id=$1 AND lease_id=$2`, owner, leaseID).Scan(&oldAttemptID); err != nil {
		terminateWorker(t, first, true)
		t.Fatal(err)
	}
	terminateWorker(t, first, true)
	if _, err := db.ExecContext(ctx, `UPDATE leases SET expires_at=clock_timestamp()+interval '250 milliseconds' WHERE owner_id=$1 AND lease_id=$2`, owner, leaseID); err != nil {
		t.Fatal(err)
	}
	waitForLeaseExpiry(t, db, owner, leaseID, 3*time.Second)
	second := startCLIWorker(t, cli, hubURL, project, issued.Value, "worker-second")
	defer terminateWorker(t, second, false)
	deadline := time.Now().Add(15 * time.Second)
	var final hub.Workflow
	for time.Now().Before(deadline) {
		if err := client.JSON(ctx, http.MethodGet, "/v1/workflows/"+string(workflow.ID), nil, &final); err == nil && final.TaskStatus == "succeeded" && final.ResultID != "" {
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	if final.TaskStatus != "succeeded" || final.ResultID == "" {
		t.Fatalf("Workflow did not complete after lease expiry: %+v", final)
	}
	var result hub.ResultRecord
	if err := client.JSON(ctx, http.MethodGet, "/v1/results/"+string(final.ResultID), nil, &result); err != nil {
		t.Fatal(err)
	}
	if result.Status != "succeeded" || len(result.Artifacts) != 1 {
		t.Fatalf("takeover Result = status %q, artifacts %d", result.Status, len(result.Artifacts))
	}
	body, err := authenticatedArtifact(client, hubURL, result.Artifacts[0].ID)
	if err != nil {
		t.Fatal(err)
	}
	if string(body) != "takeover" {
		t.Fatalf("takeover stdout artifact = %q", body)
	}
	var oldAttemptStatus, newAttemptStatus, slotStatus string
	if err := db.QueryRowContext(ctx, `SELECT status FROM attempts WHERE owner_id=$1 AND task_id=$2 ORDER BY fence LIMIT 1`, owner, workflow.FinalTaskID).Scan(&oldAttemptStatus); err != nil {
		t.Fatal(err)
	}
	if err := db.QueryRowContext(ctx, `SELECT status FROM attempts WHERE owner_id=$1 AND task_id=$2 ORDER BY fence DESC LIMIT 1`, owner, workflow.FinalTaskID).Scan(&newAttemptStatus); err != nil {
		t.Fatal(err)
	}
	if err := db.QueryRowContext(ctx, `SELECT status FROM physical_slots WHERE owner_id=$1 AND attempt_id=$2`, owner, oldAttemptID).Scan(&slotStatus); err != nil {
		t.Fatal(err)
	}
	if oldAttemptStatus != "expired" || newAttemptStatus != "completed" || slotStatus != "quarantine" {
		t.Fatalf("retry state old_attempt=%q new_attempt=%q old_slot=%q", oldAttemptStatus, newAttemptStatus, slotStatus)
	}
	var fence int64
	if err := db.QueryRowContext(ctx, `SELECT fence FROM tasks WHERE owner_id=$1 AND task_id=$2`, owner, workflow.FinalTaskID).Scan(&fence); err != nil || fence != 2 {
		t.Fatalf("Task fence = %d, %v", fence, err)
	}
	t.Logf("workflow=%s task=%s first_lease=%s first_attempt=%s result=%s old_attempt=%s new_attempt=%s old_slot=%s fence=%d", workflow.ID, workflow.FinalTaskID, leaseID, oldAttemptID, result.ID, oldAttemptStatus, newAttemptStatus, slotStatus, fence)
}

func TestCLIWorkerEchoProducesQueryableResultAndStdoutArtifact(t *testing.T) {
	service, db, dataDirectory := openWorkerFixtureWithData(t)
	owner, agent, project := newWorkerIdentity(t)
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	issued, err := service.IssuePAT(ctx, owner, agent, nil)
	if err != nil {
		t.Fatal(err)
	}
	hubURL := startHubProcess(t, dataDirectory)
	cli := buildWorkerCLI(t)
	workerProcess := startCLIWorker(t, cli, hubURL, project, issued.Value, "echo-worker")
	defer terminateWorker(t, workerProcess, false)
	waitWorkerRegistered(t, service.Database(), owner, agent, 10*time.Second)
	client, err := NewClient(hubURL, issued.Value)
	if err != nil {
		t.Fatal(err)
	}
	var workflow hub.Workflow
	if err := client.JSON(ctx, http.MethodPost, "/v1/workflows", hub.WorkflowRequest{
		ProjectID: project, Name: "echo e2e", RequiredCapabilities: []string{"shell.exec"},
		Command: []string{"sh", "-c", `test -z "${LOOM_PAT:-}" && echo loom-p1-e2e`},
	}, &workflow); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		if err := client.JSON(ctx, http.MethodGet, "/v1/workflows/"+string(workflow.ID), nil, &workflow); err == nil && workflow.TaskStatus == "succeeded" && workflow.ResultID != "" {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	if workflow.Status != "succeeded" || workflow.TaskStatus != "succeeded" || workflow.ResultID == "" {
		t.Fatalf("echo Workflow did not complete: %+v", workflow)
	}
	var persistedWorkflowStatus string
	if err := db.QueryRowContext(ctx, `SELECT status FROM workflows WHERE owner_id=$1 AND workflow_id=$2`, owner, workflow.ID).Scan(&persistedWorkflowStatus); err != nil || persistedWorkflowStatus != "succeeded" {
		t.Fatalf("persisted Workflow status = %q, %v", persistedWorkflowStatus, err)
	}
	assertWorkerSlotFree(t, db, owner, agent)
	var result hub.ResultRecord
	if err := client.JSON(ctx, http.MethodGet, "/v1/results/"+string(workflow.ResultID), nil, &result); err != nil {
		t.Fatal(err)
	}
	if result.Status != "succeeded" || len(result.Artifacts) != 1 {
		t.Fatalf("echo Result = status %q, artifacts %d", result.Status, len(result.Artifacts))
	}
	body, err := authenticatedArtifact(client, hubURL, result.Artifacts[0].ID)
	if err != nil {
		t.Fatal(err)
	}
	if string(body) != "loom-p1-e2e\n" {
		t.Fatalf("echo stdout artifact = %q", body)
	}

	var second hub.Workflow
	if err := client.JSON(ctx, http.MethodPost, "/v1/workflows", hub.WorkflowRequest{
		ProjectID: project, Name: "second echo e2e", RequiredCapabilities: []string{"shell.exec"},
		Command: []string{"sh", "-c", `echo loom-p1-e2e-second`},
	}, &second); err != nil {
		t.Fatal(err)
	}
	deadline = time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		if err := client.JSON(ctx, http.MethodGet, "/v1/workflows/"+string(second.ID), nil, &second); err == nil && second.TaskStatus == "succeeded" && second.ResultID != "" {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	if second.Status != "succeeded" || second.TaskStatus != "succeeded" || second.ResultID == "" {
		t.Fatalf("second echo Workflow did not complete on the same worker: %+v", second)
	}
	var secondResult hub.ResultRecord
	if err := client.JSON(ctx, http.MethodGet, "/v1/results/"+string(second.ResultID), nil, &secondResult); err != nil {
		t.Fatal(err)
	}
	if secondResult.Status != "succeeded" || len(secondResult.Artifacts) != 1 {
		t.Fatalf("second echo Result = status %q, artifacts %d", secondResult.Status, len(secondResult.Artifacts))
	}
	secondBody, err := authenticatedArtifact(client, hubURL, secondResult.Artifacts[0].ID)
	if err != nil {
		t.Fatal(err)
	}
	if string(secondBody) != "loom-p1-e2e-second\n" {
		t.Fatalf("second echo stdout artifact = %q", secondBody)
	}
	assertWorkerSlotFree(t, db, owner, agent)
	otherOwner, otherAgent, _ := newWorkerIdentity(t)
	otherPAT, err := service.IssuePAT(ctx, otherOwner, otherAgent, nil)
	if err != nil {
		t.Fatal(err)
	}
	otherClient, err := NewClient(hubURL, otherPAT.Value)
	if err != nil {
		t.Fatal(err)
	}
	if err := otherClient.JSON(ctx, http.MethodGet, "/v1/results/"+string(result.ID), nil, &hub.ResultRecord{}); err == nil {
		t.Fatal("cross-owner Result read was accepted")
	}
	if _, err := authenticatedArtifact(otherClient, hubURL, result.Artifacts[0].ID); err == nil {
		t.Fatal("cross-owner Artifact read was accepted")
	}
	t.Logf("workflow=%s task=%s result=%s artifact=%s bytes=%d second_workflow=%s second_result=%s", workflow.ID, workflow.FinalTaskID, result.ID, result.Artifacts[0].ID, len(body), second.ID, secondResult.ID)
}

func assertWorkerSlotFree(t *testing.T, db *sql.DB, owner, agent model.ID) {
	t.Helper()
	var freeSlots int
	if err := db.QueryRowContext(t.Context(), `SELECT count(*) FROM physical_slots p
JOIN agent_instances i ON i.owner_id=p.owner_id AND i.resource_domain=p.resource_domain AND p.slot_id=i.instance_id::text||'/0'
WHERE p.owner_id=$1 AND i.agent_id=$2 AND p.status='free' AND p.attempt_id IS NULL`, owner, agent).Scan(&freeSlots); err != nil {
		t.Fatal(err)
	}
	if freeSlots != 1 {
		t.Fatalf("worker free physical slot count = %d, want 1", freeSlots)
	}
}

func TestWorkerResubscribesAfterExpiredSubscriptionAndRecoversWakeup(t *testing.T) {
	service, db, _ := openWorkerFixtureWithData(t)
	owner, agent, project := newWorkerIdentity(t)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	var injectRenewFailure atomic.Bool
	var observedRenewFailure atomic.Bool
	issued, err := service.IssuePAT(ctx, owner, agent, nil)
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(httpapi.New(service))
	defer server.Close()
	ready := make(chan hub.AgentInstance, 1)
	worker, err := New(Config{
		HubURL: server.URL, PAT: issued.Value, ProjectID: project, Name: "renewal recovery",
		Capabilities: []string{"shell.exec"}, Heartbeat: 80 * time.Millisecond, RetryDelay: 20 * time.Millisecond,
		OnReady: func(instance hub.AgentInstance) {
			injectRenewFailure.Store(true)
			ready <- instance
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	worker.client.HTTP.Transport = roundTripperFunc(func(request *http.Request) (*http.Response, error) {
		if request.Method == http.MethodPost && request.URL.Path == "/v1/subscriptions" && injectRenewFailure.CompareAndSwap(true, false) {
			observedRenewFailure.Store(true)
			return nil, errors.New("injected subscription renewal failure")
		}
		return http.DefaultTransport.RoundTrip(request)
	})
	finished := make(chan error, 1)
	go func() { finished <- worker.Run(ctx) }()
	stopped := false
	defer func() {
		if !stopped {
			cancel()
			select {
			case err := <-finished:
				if err != nil {
					t.Errorf("worker returned after cancellation: %v", err)
				}
			case <-time.After(2 * time.Second):
				t.Error("worker did not stop after test cancellation")
			}
		}
	}()
	var instance hub.AgentInstance
	select {
	case instance = <-ready:
	case <-ctx.Done():
		t.Fatal("worker did not become ready")
	}
	worker.mu.Lock()
	oldSubscription := worker.subscription
	worker.mu.Unlock()
	if oldSubscription.ID == "" {
		t.Fatal("decoded subscription ID is empty")
	}
	if _, err := db.ExecContext(ctx, `UPDATE subscriptions SET expires_at=clock_timestamp()+interval '30 milliseconds' WHERE owner_id=$1 AND subscription_id=$2`, owner, oldSubscription.ID); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		worker.mu.Lock()
		current := worker.subscription
		worker.mu.Unlock()
		if current.ID != "" && current.ID != oldSubscription.ID && current.Revision > oldSubscription.Revision {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	worker.mu.Lock()
	newSubscription := worker.subscription
	worker.mu.Unlock()
	if newSubscription.ID == "" || newSubscription.ID == oldSubscription.ID || newSubscription.Revision <= oldSubscription.Revision || !newSubscription.Expires.After(time.Now()) {
		t.Fatalf("worker did not replace expired subscription: old=%+v new=%+v", oldSubscription, newSubscription)
	}
	if !observedRenewFailure.Load() {
		t.Fatal("subscription renewal failure was not injected")
	}
	if instance.ID == "" {
		t.Fatal("worker instance ID is empty")
	}
	client, err := NewClient(server.URL, issued.Value)
	if err != nil {
		t.Fatal(err)
	}
	var workflow hub.Workflow
	if err := client.JSON(ctx, http.MethodPost, "/v1/workflows", hub.WorkflowRequest{
		ProjectID: project, Name: "wake after subscription recovery", RequiredCapabilities: []string{"shell.exec"},
		Command: []string{"sh", "-c", `echo subscription-recovered`},
	}, &workflow); err != nil {
		t.Fatal(err)
	}
	deadline = time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if err := client.JSON(ctx, http.MethodGet, "/v1/workflows/"+string(workflow.ID), nil, &workflow); err == nil && workflow.Status == "succeeded" && workflow.ResultID != "" {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if workflow.Status != "succeeded" || workflow.TaskStatus != "succeeded" || workflow.ResultID == "" {
		t.Fatalf("worker did not receive wake-up after resubscribe: %+v", workflow)
	}
	cancel()
	if err := <-finished; err != nil {
		t.Fatalf("worker returned error: %v", err)
	}
	stopped = true
}

func TestWorkerRecoversAfterCommittedRenewalResponseIsLost(t *testing.T) {
	service, db, _ := openWorkerFixtureWithData(t)
	owner, agent, project := newWorkerIdentity(t)
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	issued, err := service.IssuePAT(ctx, owner, agent, nil)
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(httpapi.New(service))
	defer server.Close()
	type readyState struct {
		instance hub.AgentInstance
		sub      subscriptionState
	}
	ready := make(chan readyState, 1)
	droppedRenewal := make(chan subscriptionState, 1)
	var dropNext atomic.Bool
	var worker *Worker
	worker, err = New(Config{
		HubURL: server.URL, PAT: issued.Value, ProjectID: project, Name: "lost renewal reply",
		Capabilities: []string{"shell.exec"}, Heartbeat: 60 * time.Millisecond, RetryDelay: 10 * time.Millisecond,
		OnReady: func(instance hub.AgentInstance) {
			worker.mu.Lock()
			sub := worker.subscription
			worker.mu.Unlock()
			ready <- readyState{instance: instance, sub: sub}
			dropNext.Store(true)
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	worker.client.HTTP.Transport = roundTripperFunc(func(request *http.Request) (*http.Response, error) {
		if request.Method == http.MethodPost && request.URL.Path == "/v1/subscriptions" && dropNext.CompareAndSwap(true, false) {
			response, err := http.DefaultTransport.RoundTrip(request)
			if err != nil {
				return nil, err
			}
			if response.StatusCode < 200 || response.StatusCode >= 300 {
				return response, nil
			}
			body, readErr := io.ReadAll(response.Body)
			_ = response.Body.Close()
			if readErr != nil {
				return nil, readErr
			}
			var committed subscriptionState
			if err := json.Unmarshal(body, &committed); err != nil {
				return nil, err
			}
			droppedRenewal <- committed
			return nil, errors.New("injected loss after committed renewal response")
		}
		return http.DefaultTransport.RoundTrip(request)
	})
	finished := make(chan error, 1)
	go func() { finished <- worker.Run(ctx) }()
	stopped := false
	defer func() {
		if !stopped {
			cancel()
			select {
			case err := <-finished:
				if err != nil {
					t.Errorf("worker returned after cancellation: %v", err)
				}
			case <-time.After(2 * time.Second):
				t.Error("worker did not stop after test cancellation")
			}
		}
	}()
	var started readyState
	select {
	case started = <-ready:
	case <-ctx.Done():
		t.Fatal("worker did not become ready")
	}
	if started.sub.ID == "" {
		t.Fatal("initial subscription ID is empty")
	}
	var committed subscriptionState
	select {
	case committed = <-droppedRenewal:
	case <-ctx.Done():
		t.Fatal("committed renewal response was not dropped")
	}
	if committed.ID != started.sub.ID || committed.Revision != started.sub.Revision+1 {
		t.Fatalf("dropped response did not follow a committed renewal: initial=%+v committed=%+v", started.sub, committed)
	}
	var storedRevision int64
	if err := db.QueryRowContext(ctx, `SELECT revision FROM subscriptions WHERE owner_id=$1 AND subscription_id=$2`, owner, committed.ID).Scan(&storedRevision); err != nil || storedRevision != committed.Revision {
		t.Fatalf("persisted revision after lost reply = %d, want %d, %v", storedRevision, committed.Revision, err)
	}
	if _, err := db.ExecContext(ctx, `UPDATE subscriptions SET expires_at=clock_timestamp()+interval '30 milliseconds' WHERE owner_id=$1 AND subscription_id=$2`, owner, committed.ID); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(5 * time.Second)
	var recovered subscriptionState
	for time.Now().Before(deadline) {
		worker.mu.Lock()
		recovered = worker.subscription
		worker.mu.Unlock()
		if recovered.ID != "" && recovered.ID != committed.ID && recovered.Revision > committed.Revision && recovered.Status == "active" && recovered.Expires.After(time.Now()) {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if recovered.ID == "" || recovered.ID == committed.ID || recovered.Revision <= committed.Revision || recovered.Status != "active" || !recovered.Expires.After(time.Now()) {
		t.Fatalf("worker did not recover an active current binding: initial=%+v committed=%+v recovered=%+v", started.sub, committed, recovered)
	}
	client, err := NewClient(server.URL, issued.Value)
	if err != nil {
		t.Fatal(err)
	}
	var workflow hub.Workflow
	if err := client.JSON(ctx, http.MethodPost, "/v1/workflows", hub.WorkflowRequest{
		ProjectID: project, Name: "wake after lost renewal reply", RequiredCapabilities: []string{"shell.exec"},
		Command: []string{"sh", "-c", `echo renewal-recovered`},
	}, &workflow); err != nil {
		t.Fatal(err)
	}
	deadline = time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if err := client.JSON(ctx, http.MethodGet, "/v1/workflows/"+string(workflow.ID), nil, &workflow); err == nil && workflow.Status == "succeeded" && workflow.ResultID != "" {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if workflow.Status != "succeeded" || workflow.TaskStatus != "succeeded" || workflow.ResultID == "" {
		t.Fatalf("worker did not receive wake-up after lost committed renewal: %+v", workflow)
	}
	cancel()
	if err := <-finished; err != nil {
		t.Fatalf("worker returned after cancellation: %v", err)
	}
	stopped = true
}

func TestWorkerRenewsLegacySubscriptionFilterAndRecoversWakeup(t *testing.T) {
	service, db, _ := openWorkerFixtureWithData(t)
	owner, agent, project := newWorkerIdentity(t)
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	issued, err := service.IssuePAT(ctx, owner, agent, nil)
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(httpapi.New(service))
	defer server.Close()
	type readyState struct {
		subID model.ID
		err   error
	}
	ready := make(chan readyState, 1)
	var worker *Worker
	worker, err = New(Config{
		HubURL: server.URL, PAT: issued.Value, ProjectID: project, Name: "legacy subscription filter",
		Capabilities: []string{"shell.exec"}, Heartbeat: 60 * time.Millisecond, RetryDelay: 10 * time.Millisecond,
		OnReady: func(hub.AgentInstance) {
			worker.mu.Lock()
			sub := worker.subscription
			worker.mu.Unlock()
			_, err := db.ExecContext(ctx, `UPDATE subscriptions SET filters=jsonb_set(filters,'{authorization_binding}',(filters->'authorization_binding')-'project_id',true) WHERE owner_id=$1 AND subscription_id=$2`, owner, sub.ID)
			ready <- readyState{subID: sub.ID, err: err}
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	finished := make(chan error, 1)
	go func() { finished <- worker.Run(ctx) }()
	stopped := false
	defer func() {
		if !stopped {
			cancel()
			select {
			case err := <-finished:
				if err != nil {
					t.Errorf("worker returned after cancellation: %v", err)
				}
			case <-time.After(2 * time.Second):
				t.Error("worker did not stop after test cancellation")
			}
		}
	}()
	var started readyState
	select {
	case started = <-ready:
	case <-ctx.Done():
		t.Fatal("worker did not become ready")
	}
	if started.err != nil {
		t.Fatalf("construct legacy filter: %v", started.err)
	}
	var projectInFilter string
	var revision int64
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		err := db.QueryRowContext(ctx, `SELECT COALESCE(filters->'authorization_binding'->>'project_id',''),revision FROM subscriptions WHERE owner_id=$1 AND subscription_id=$2`, owner, started.subID).Scan(&projectInFilter, &revision)
		if err == nil && projectInFilter == string(project) && revision > 1 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if projectInFilter != string(project) || revision <= 1 {
		t.Fatalf("legacy filter was not upgraded: project=%q revision=%d", projectInFilter, revision)
	}
	client, err := NewClient(server.URL, issued.Value)
	if err != nil {
		t.Fatal(err)
	}
	var workflow hub.Workflow
	if err := client.JSON(ctx, http.MethodPost, "/v1/workflows", hub.WorkflowRequest{
		ProjectID: project, Name: "wake after legacy filter upgrade", RequiredCapabilities: []string{"shell.exec"},
		Command: []string{"sh", "-c", `echo legacy-filter-recovered`},
	}, &workflow); err != nil {
		t.Fatal(err)
	}
	deadline = time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if err := client.JSON(ctx, http.MethodGet, "/v1/workflows/"+string(workflow.ID), nil, &workflow); err == nil && workflow.Status == "succeeded" && workflow.ResultID != "" {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if workflow.Status != "succeeded" || workflow.TaskStatus != "succeeded" || workflow.ResultID == "" {
		t.Fatalf("worker did not receive wake-up after legacy filter upgrade: %+v", workflow)
	}
	cancel()
	if err := <-finished; err != nil {
		t.Fatalf("worker returned after cancellation: %v", err)
	}
	stopped = true
}

type roundTripperFunc func(*http.Request) (*http.Response, error)

func (f roundTripperFunc) RoundTrip(request *http.Request) (*http.Response, error) {
	return f(request)
}

func openWorkerFixtureWithData(t *testing.T) (*hub.Service, *sql.DB, string) {
	t.Helper()
	dsn := os.Getenv("LOOM_PG_FIXTURE_DSN")
	if dsn == "" {
		t.Skip("LOOM_PG_FIXTURE_DSN is required for worker PostgreSQL integration tests")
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
	dataDirectory := t.TempDir()
	blobs, err := blobstore.NewLocal(filepath.Join(dataDirectory, "blobs"))
	if err != nil {
		_ = db.Close()
		t.Fatal(err)
	}
	service, err := hub.New(ctx, db, filepath.Join(dataDirectory, "audit"), blobs)
	if err != nil {
		_ = db.Close()
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	return service, db, dataDirectory
}

func startHubProcess(t *testing.T, dataDirectory string) string {
	t.Helper()
	_, file, _, ok := runtime.Caller(0)
	if !ok {
		t.Fatal("cannot determine hub test source path")
	}
	repository := filepath.Clean(filepath.Join(filepath.Dir(file), "../.."))
	binary := filepath.Join(t.TempDir(), "loom-hub")
	build := exec.Command("go", "build", "-o", binary, "./cmd/loom")
	build.Dir = repository
	if output, err := build.CombinedOutput(); err != nil {
		t.Fatalf("build loom hub: %v\n%s", err, output)
	}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	address := listener.Addr().String()
	if err := listener.Close(); err != nil {
		t.Fatal(err)
	}
	command := exec.Command(binary)
	command.Dir = repository
	command.Env = []string{
		"LOOM_DATABASE_URL=" + os.Getenv("LOOM_PG_FIXTURE_DSN"),
		"LOOM_DATA_DIR=" + dataDirectory,
		"LOOM_LISTEN_ADDR=" + address,
	}
	command.Stdout = io.Discard
	command.Stderr = io.Discard
	if err := command.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := command.Process.Signal(syscall.SIGTERM); err != nil && !errors.Is(err, os.ErrProcessDone) {
			t.Errorf("signal hub shutdown: %v", err)
		}
		finished := make(chan error, 1)
		go func() { finished <- command.Wait() }()
		select {
		case err := <-finished:
			if err != nil {
				t.Errorf("hub process exited after signal: %v", err)
			}
		case <-time.After(5 * time.Second):
			_ = command.Process.Kill()
			if err := <-finished; err == nil {
				t.Error("killed hub process returned without an error")
			}
			t.Error("hub process did not shut down gracefully")
		}
	})
	client := &http.Client{Timeout: 300 * time.Millisecond}
	deadline := time.Now().Add(10 * time.Second)
	endpoint := "http://" + address + "/healthz"
	for time.Now().Before(deadline) {
		response, err := client.Get(endpoint)
		if err == nil {
			_ = response.Body.Close()
			if response.StatusCode == http.StatusOK {
				return "http://" + address
			}
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatal("hub process did not become healthy")
	return ""
}

func newWorkerIdentity(t *testing.T) (model.ID, model.ID, model.ID) {
	t.Helper()
	owner, err := model.NewID()
	if err != nil {
		t.Fatal(err)
	}
	agent, err := model.NewID()
	if err != nil {
		t.Fatal(err)
	}
	project, err := model.NewID()
	if err != nil {
		t.Fatal(err)
	}
	return owner, agent, project
}

func buildWorkerCLI(t *testing.T) string {
	t.Helper()
	_, file, _, ok := runtime.Caller(0)
	if !ok {
		t.Fatal("cannot determine worker test source path")
	}
	repository := filepath.Clean(filepath.Join(filepath.Dir(file), "../.."))
	path := filepath.Join(t.TempDir(), "loom-cli")
	command := exec.Command("go", "build", "-o", path, "./cmd/loom-cli")
	command.Dir = repository
	if output, err := command.CombinedOutput(); err != nil {
		t.Fatalf("build loom-cli: %v\n%s", err, output)
	}
	return path
}

func startCLIWorker(t *testing.T, cli, hubURL string, project model.ID, pat, name string) *exec.Cmd {
	t.Helper()
	command := exec.Command(cli, "worker", "-hub", hubURL, "-project", string(project), "-name", name, "-capabilities", "shell.exec")
	command.Env = append(os.Environ(), "LOOM_PAT="+pat)
	command.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	if err := command.Start(); err != nil {
		t.Fatal(err)
	}
	return command
}

func waitWorkerRegistered(t *testing.T, db *sql.DB, owner, agent model.ID, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		var count int
		if err := db.QueryRow(`SELECT count(*) FROM agent_instances WHERE owner_id=$1 AND agent_id=$2 AND status='active' AND expires_at>clock_timestamp()`, owner, agent).Scan(&count); err == nil && count > 0 {
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatal("worker did not register an active instance")
}

func waitForFile(t *testing.T, path string, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if _, err := os.Stat(path); err == nil {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatal("first worker did not enter its external command")
}

func waitForLeaseExpiry(t *testing.T, db *sql.DB, owner, leaseID model.ID, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		var expired bool
		if err := db.QueryRow(`SELECT expires_at<=clock_timestamp() FROM leases WHERE owner_id=$1 AND lease_id=$2`, owner, leaseID).Scan(&expired); err == nil && expired {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatal("killed worker lease did not expire")
}

func terminateWorker(t *testing.T, command *exec.Cmd, force bool) {
	t.Helper()
	if command == nil || command.Process == nil {
		return
	}
	if force {
		if err := syscall.Kill(-command.Process.Pid, syscall.SIGKILL); err != nil && err != syscall.ESRCH {
			t.Errorf("kill worker process group: %v", err)
		}
	} else {
		_ = command.Process.Signal(syscall.SIGTERM)
	}
	if err := command.Wait(); err != nil && !force {
		t.Errorf("wait for worker process: %v", err)
	}
}

func authenticatedArtifact(client *Client, serverURL string, artifactID model.ID) ([]byte, error) {
	request, err := http.NewRequest(http.MethodGet, serverURL+"/v1/artifacts/"+string(artifactID), nil)
	if err != nil {
		return nil, err
	}
	request.Header.Set("Authorization", "Bearer "+client.PAT)
	response, err := client.HTTP.Do(request)
	if err != nil {
		return nil, err
	}
	defer func() { _ = response.Body.Close() }()
	if response.StatusCode != http.StatusOK {
		return nil, errors.New("artifact HTTP read failed")
	}
	return io.ReadAll(response.Body)
}
