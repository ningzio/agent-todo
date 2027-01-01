package worker

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/ningzio/agent-todo/loom/internal/hub"
	"github.com/ningzio/agent-todo/loom/internal/platform/postgres"
	"github.com/ningzio/agent-todo/loom/internal/result"
	"github.com/ningzio/agent-todo/loom/model"
)

func TestWorkerRunsCommandAcrossHTTPAndSubmitsStdout(t *testing.T) {
	newID := func() model.ID {
		t.Helper()
		id, err := model.NewID()
		if err != nil {
			t.Fatal(err)
		}
		return id
	}
	ownerID, projectID, workflowID, taskID := newID(), newID(), newID(), newID()
	instance := hub.AgentInstance{ID: newID(), Generation: 1, CardVersion: 1, ResourceDomain: "local-test"}
	subscriptionID := newID()
	attemptID, leaseID := newID(), newID()
	resultID, artifactID := newID(), newID()
	workflow := hub.Workflow{ID: workflowID, OwnerID: ownerID, ProjectID: projectID, FinalTaskID: taskID, Status: "running", TaskStatus: "ready"}
	claimed := hub.ClaimedTask{
		WorkflowID: workflowID, ProjectID: projectID, TaskID: taskID, Generation: 1, Definition: 1,
		LeaseID: leaseID, AttemptID: attemptID, Fence: 1,
		Brief: hub.TaskBrief{Name: "worker transport", Command: []string{"echo", "worker-http"}},
	}
	submitted := make(chan struct{}, 1)
	uploaded := make(chan string, 1)
	heartbeats := make(chan struct{}, 1)
	deregistered := make(chan struct{}, 1)
	subscriptionRevision := int64(0)

	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		writer.Header().Set("Content-Type", "application/json")
		encode := func(value any) { _ = json.NewEncoder(writer).Encode(value) }
		switch request.URL.Path {
		case "/v1/agents/register":
			encode(instance)
		case "/v1/agents/heartbeat":
			select {
			case heartbeats <- struct{}{}:
			default:
			}
			encode(map[string]string{"status": "active"})
		case "/v1/agents/deregister":
			select {
			case deregistered <- struct{}{}:
			default:
			}
			encode(map[string]string{"status": "revoked"})
		case "/v1/subscriptions":
			var body struct {
				Operation string `json:"operation"`
			}
			if err := json.NewDecoder(request.Body).Decode(&body); err != nil {
				t.Errorf("decode subscription request: %v", err)
				writer.WriteHeader(http.StatusBadRequest)
				return
			}
			if body.Operation == "subscribe" {
				subscriptionRevision = 1
			} else {
				subscriptionRevision++
			}
			encode(subscriptionState{ID: subscriptionID, Revision: subscriptionRevision, Status: "active", Target: string(instance.ID)})
		case "/v1/agents/wakeups":
			writer.Header().Set("Content-Type", "text/event-stream")
			writer.WriteHeader(http.StatusOK)
			writer.(http.Flusher).Flush()
			select {
			case <-request.Context().Done():
				return
			case <-time.After(50 * time.Millisecond):
			}
			_, _ = fmt.Fprintf(writer, "event: task-ready\ndata: %s\n\n", mustJSON(t, workflow))
			writer.(http.Flusher).Flush()
			<-request.Context().Done()
		case "/v1/tasks/claim":
			encode(claimed)
		case "/v1/tasks/start", "/v1/tasks/progress", "/v1/tasks/renew":
			encode(map[string]string{"status": "ok"})
		case "/v1/blobs":
			data, err := io.ReadAll(request.Body)
			if err != nil {
				t.Errorf("read uploaded artifact: %v", err)
			}
			uploaded <- string(data)
			digest := sha256.Sum256(data)
			encode(hub.ArtifactUpload{ID: artifactID, Object: result.BlobObject{
				Digest: hex.EncodeToString(digest[:]), Size: int64(len(data)), MediaType: "text/plain; charset=utf-8",
			}})
		case "/v1/tasks/submit":
			var body hub.SubmitRequest
			if err := json.NewDecoder(request.Body).Decode(&body); err != nil {
				t.Errorf("decode submit request: %v", err)
				writer.WriteHeader(http.StatusBadRequest)
				return
			}
			if body.LeaseID != leaseID || body.ExitCode != 0 || len(body.Artifacts) != 1 || body.Artifacts[0].ID != artifactID || body.Artifacts[0].Role != "stdout" {
				t.Errorf("unexpected submit request: %+v", body)
			}
			encode(map[string]model.ID{"result_id": resultID})
			select {
			case submitted <- struct{}{}:
			default:
			}
		default:
			writer.WriteHeader(http.StatusNotFound)
		}
	}))
	defer server.Close()

	worker, err := New(Config{
		HubURL: server.URL, PAT: "one-time-test-token", ProjectID: projectID, Name: "http worker",
		Capabilities: []string{"shell.exec"}, Heartbeat: 10 * time.Millisecond, RetryDelay: time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	finished := make(chan error, 1)
	go func() { finished <- worker.Run(ctx) }()
	select {
	case <-submitted:
		cancel()
	case <-ctx.Done():
		t.Fatal("worker did not submit a Result")
	}
	if err := <-finished; err != nil {
		t.Fatalf("worker returned error: %v", err)
	}
	select {
	case stdout := <-uploaded:
		if stdout != "worker-http\n" {
			t.Fatalf("uploaded stdout = %q", stdout)
		}
	default:
		t.Fatal("worker did not upload command stdout")
	}
	select {
	case <-heartbeats:
	default:
		t.Fatal("worker did not send an agent heartbeat")
	}
	select {
	case <-deregistered:
	default:
		t.Fatal("worker did not deregister on shutdown")
	}
}

func TestSubscriptionResponseJSONContract(t *testing.T) {
	id, err := model.NewID()
	if err != nil {
		t.Fatal(err)
	}
	encoded, err := json.Marshal(postgres.Subscription{ID: id, Revision: 4, Status: "active", Target: "instance", Expires: time.Unix(123, 0).UTC()})
	if err != nil {
		t.Fatal(err)
	}
	var decoded subscriptionState
	if err := json.Unmarshal(encoded, &decoded); err != nil {
		t.Fatal(err)
	}
	wantExpiry := time.Unix(123, 0).UTC()
	if decoded.ID != id || decoded.Revision != 4 || decoded.Status != "active" || decoded.Target != "instance" || !decoded.Expires.Equal(wantExpiry) {
		t.Fatalf("subscription response decoded as %+v from %s", decoded, encoded)
	}
}

func mustJSON(t *testing.T, value any) string {
	t.Helper()
	encoded, err := json.Marshal(value)
	if err != nil {
		t.Fatal(err)
	}
	return string(encoded)
}

func TestWorkerSubscriptionRecoveryAfterEmptyRenewal(t *testing.T) {
	for _, status := range []string{"expired", "unsubscribed"} {
		t.Run(status, func(t *testing.T) {
			id := func() model.ID {
				id, err := model.NewID()
				if err != nil {
					t.Fatal(err)
				}
				return id
			}
			instance := id()
			initial := subscriptionState{ID: id(), Revision: 3, Target: string(instance), Status: "active"}
			current := initial
			current.Revision++
			current.Status = status
			replacement := subscriptionState{ID: id(), Revision: 5, Target: string(instance), Status: "active"}
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				var request struct {
					Operation string `json:"operation"`
					subscriptionState
				}
				if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
					t.Error(err)
					return
				}
				switch request.Operation {
				case "renew":
					_ = json.NewEncoder(w).Encode(map[string]string{"status": "active"})
				case "current":
					if request.ID != "" || request.Revision != 0 {
						t.Error("lookup used the stale binding")
					}
					_ = json.NewEncoder(w).Encode(current)
				case "subscribe":
					if status != "expired" || request.ID != current.ID || request.Revision != current.Revision {
						t.Error("resubscribe did not use the current expired binding")
					}
					_ = json.NewEncoder(w).Encode(replacement)
				default:
					t.Errorf("unexpected operation %q", request.Operation)
				}
			}))
			defer server.Close()
			worker := Worker{config: Config{ProjectID: id()}, client: &Client{BaseURL: server.URL, HTTP: server.Client()}}
			got, err := worker.renewSubscription(t.Context(), instance, initial)
			if status == "expired" && (got != replacement || err != nil) {
				t.Fatalf("resubscribe: got %+v, %v", got, err)
			}
			if status == "unsubscribed" && (got.ID != "" || err == nil) {
				t.Fatal("explicit unsubscribe must not be undone by recovery")
			}
		})
	}
}
