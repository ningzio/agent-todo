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
	for _, expire := range []bool{false, true} {
		name := "live renewal"
		if expire {
			name = "expired renewal and lost replacement reply"
		}
		t.Run(name, func(t *testing.T) {
			f := newSubscriptionFixture(t)
			dropped := make(chan subscriptionState, 1)
			resume := make(chan struct{})
			var lostRenewal, lostReplacement atomic.Bool
			var reads atomic.Int32
			f.worker.client.HTTP.Transport = roundTripperFunc(func(request *http.Request) (*http.Response, error) {
				if request.URL.Path != "/v1/subscriptions" {
					return http.DefaultTransport.RoundTrip(request)
				}
				body, err := request.GetBody()
				if err != nil {
					return nil, err
				}
				var operation struct {
					Operation string   `json:"operation"`
					ID        model.ID `json:"subscription_id"`
				}
				err = json.NewDecoder(body).Decode(&operation)
				_ = body.Close()
				if err != nil {
					return nil, err
				}
				if operation.Operation == "current" {
					reads.Add(1)
				}
				response, err := http.DefaultTransport.RoundTrip(request)
				if err != nil || response.StatusCode != http.StatusOK {
					return response, err
				}
				firstRenewal := operation.Operation == "renew" && lostRenewal.CompareAndSwap(false, true)
				replacement := expire && operation.Operation == "subscribe" && operation.ID != "" && lostReplacement.CompareAndSwap(false, true)
				if !firstRenewal && !replacement {
					return response, nil
				}
				var committed subscriptionState
				err = json.NewDecoder(response.Body).Decode(&committed)
				_ = response.Body.Close()
				if err != nil {
					return nil, err
				}
				if firstRenewal {
					dropped <- committed
					select {
					case <-resume:
					case <-request.Context().Done():
						return nil, request.Context().Err()
					}
				}
				return nil, errors.New("injected lost committed " + operation.Operation + " response")
			})
			initial := f.start(t, nil)
			var committed subscriptionState
			select {
			case committed = <-dropped:
			case <-f.ctx.Done():
				t.Fatal("no committed renewal to drop")
			}
			var stored int64
			if err := f.db.QueryRowContext(f.ctx, `SELECT revision FROM subscriptions WHERE owner_id=$1 AND subscription_id=$2`, f.owner, initial.ID).Scan(&stored); err != nil {
				t.Fatal(err)
			}
			if committed.ID != initial.ID || committed.Revision != initial.Revision+1 || stored != committed.Revision {
				t.Fatalf("initial=%+v dropped=%+v stored revision=%d", initial, committed, stored)
			}
			// The transport holds the lost response until expiry and queueing
			// are visible in PostgreSQL. Recovery cannot win a timing race.
			if expire {
				if _, err := f.db.ExecContext(f.ctx, `UPDATE subscriptions SET expires_at=clock_timestamp() WHERE owner_id=$1 AND subscription_id=$2`, f.owner, committed.ID); err != nil {
					t.Fatal(err)
				}
			}
			queued := f.enqueue(t, "queued during recovery")
			close(resume)
			wantRows, wantReads := 1, int32(1)
			if expire {
				wantRows, wantReads = 2, 2
			}
			// A subsequent successful renewal proves the worker retained the
			// recovered ID and revision, even if the replacement reply was lost.
			minRev := committed.Revision + int64(wantRows)
			f.await(t, func() bool {
				sub := f.current()
				return sub.Status == "active" && sub.Revision >= minRev && sub.Expires.After(time.Now()) &&
					sub.ID != "" && (sub.ID != initial.ID) == expire
			}, "worker did not renew its recovered binding")
			if lostReplacement.Load() != expire || reads.Load() != wantReads {
				t.Fatalf("lost replacement=%v binding reads=%d, want %v/%d", lostReplacement.Load(), reads.Load(), expire, wantReads)
			}
			var total, active, current int
			if err := f.db.QueryRowContext(f.ctx, `SELECT count(*),
 count(*) FILTER (WHERE s.status='active' AND s.expires_at>clock_timestamp()),
 count(*) FILTER (WHERE s.subscription_id=$2 AND b.revision=s.revision)
 FROM subscriptions s LEFT JOIN subscription_bindings b ON b.owner_id=s.owner_id AND b.binding_key=s.binding_key AND b.current_subscription_id=s.subscription_id
 WHERE s.owner_id=$1`, f.owner, f.current().ID).Scan(&total, &active, &current); err != nil {
				t.Fatal(err)
			}
			if total != wantRows || active != 1 || current != 1 {
				t.Fatalf("subscriptions total/active/current = %d/%d/%d, want %d/1/1", total, active, current, wantRows)
			}
			f.awaitResult(t, queued)
			f.awaitResult(t, f.enqueue(t, "new task after recovery"))
		})
	}
}

func TestWorkerRenewsLegacySubscriptionFilterAndRecoversWakeup(t *testing.T) {
	f := newSubscriptionFixture(t)
	initial := f.start(t, func(sub subscriptionState) error {
		// OnReady runs before both keepAlive and the first SSE request.
		var present bool
		err := f.db.QueryRowContext(f.ctx, `UPDATE subscriptions SET filters=filters #- '{authorization_binding,project_id}'
 WHERE owner_id=$1 AND subscription_id=$2 RETURNING filters->'authorization_binding' ? 'project_id'`, f.owner, sub.ID).Scan(&present)
		if err == nil && present {
			return errors.New("legacy fixture still has project_id")
		}
		return err
	})
	f.await(t, func() bool {
		var project string
		var revision int64
		err := f.db.QueryRowContext(f.ctx, `SELECT coalesce(filters#>>'{authorization_binding,project_id}',''),revision
 FROM subscriptions WHERE owner_id=$1 AND subscription_id=$2`, f.owner, initial.ID).Scan(&project, &revision)
		if err != nil {
			t.Fatal(err)
		}
		return project == string(f.project) && revision > initial.Revision && f.current().ID == initial.ID
	}, "legacy subscription was not upgraded in place")
	f.awaitResult(t, f.enqueue(t, "new task after filter upgrade"))
}

type subscriptionFixture struct {
	ctx            context.Context
	cancel         context.CancelFunc
	db             *sql.DB
	owner, project model.ID
	worker         *Worker
	client         *Client
}

func newSubscriptionFixture(t *testing.T) *subscriptionFixture {
	t.Helper()
	service, db, _ := openWorkerFixtureWithData(t)
	owner, agent, project := newWorkerIdentity(t)
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	t.Cleanup(cancel)
	issued, err := service.IssuePAT(ctx, owner, agent, nil)
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(httpapi.New(service))
	t.Cleanup(server.Close)
	worker, err := New(Config{
		HubURL: server.URL, PAT: issued.Value, ProjectID: project, Name: "subscription recovery",
		Capabilities: []string{"shell.exec"}, Heartbeat: 80 * time.Millisecond, RetryDelay: 20 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	client, err := NewClient(server.URL, issued.Value)
	if err != nil {
		t.Fatal(err)
	}
	return &subscriptionFixture{ctx: ctx, cancel: cancel, db: db, owner: owner, project: project, worker: worker, client: client}
}

func (f *subscriptionFixture) current() subscriptionState {
	f.worker.mu.Lock()
	defer f.worker.mu.Unlock()
	return f.worker.subscription
}

func (f *subscriptionFixture) start(t *testing.T, prepare func(subscriptionState) error) subscriptionState {
	t.Helper()
	ready := make(chan error, 1)
	f.worker.config.OnReady = func(hub.AgentInstance) {
		var err error
		if prepare != nil {
			err = prepare(f.current())
		}
		ready <- err
	}
	finished := make(chan error, 1)
	go func() { finished <- f.worker.Run(f.ctx) }()
	t.Cleanup(func() {
		f.cancel()
		select {
		case err := <-finished:
			if err != nil {
				t.Errorf("worker returned: %v", err)
			}
		case <-time.After(2 * time.Second):
			t.Error("worker shutdown timed out")
		}
	})
	select {
	case err := <-ready:
		if err != nil {
			t.Fatal(err)
		}
	case <-f.ctx.Done():
		t.Fatal("worker did not become ready")
	}
	return f.current()
}

func (f *subscriptionFixture) enqueue(t *testing.T, name string) model.ID {
	t.Helper()
	var workflow hub.Workflow
	if err := f.client.JSON(f.ctx, http.MethodPost, "/v1/workflows", hub.WorkflowRequest{
		ProjectID: f.project, Name: name, RequiredCapabilities: []string{"shell.exec"}, Command: []string{"echo", name},
	}, &workflow); err != nil {
		t.Fatal(err)
	}
	return workflow.ID
}

func (f *subscriptionFixture) awaitResult(t *testing.T, id model.ID) {
	t.Helper()
	f.await(t, func() bool {
		var workflow hub.Workflow
		if err := f.client.JSON(f.ctx, http.MethodGet, "/v1/workflows/"+string(id), nil, &workflow); err != nil {
			t.Fatal(err)
		}
		return workflow.Status == "succeeded" && workflow.TaskStatus == "succeeded" && workflow.ResultID != ""
	}, "worker did not complete "+string(id))
}

func (f *subscriptionFixture) await(t *testing.T, condition func() bool, failure string) {
	t.Helper()
	deadline := time.After(5 * time.Second)
	ticker := time.NewTicker(20 * time.Millisecond)
	defer ticker.Stop()
	for !condition() {
		select {
		case <-deadline:
			t.Fatal(failure, f.current())
		case <-f.ctx.Done():
			t.Fatal(f.ctx.Err())
		case <-ticker.C:
		}
	}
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
