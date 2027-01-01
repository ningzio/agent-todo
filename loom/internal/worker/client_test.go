package worker

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestJSONHonorsConfiguredClientTimeout(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, _ *http.Request) {
		time.Sleep(40 * time.Millisecond)
		_, _ = fmt.Fprint(writer, `{}`)
	}))
	defer server.Close()
	client := &Client{BaseURL: server.URL, PAT: "test", HTTP: &http.Client{Timeout: 10 * time.Millisecond}}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := client.JSON(ctx, http.MethodGet, "/slow", nil, nil); err == nil {
		t.Fatal("JSON request ignored the configured HTTP timeout")
	}
}

func TestWakeupsStreamOutlivesConfiguredClientTimeout(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		writer.Header().Set("Content-Type", "text/event-stream")
		writer.WriteHeader(http.StatusOK)
		writer.(http.Flusher).Flush()
		time.Sleep(40 * time.Millisecond)
		_, _ = fmt.Fprint(writer, "data: {\"workflow_id\":\"workflow-test\"}\n\n")
		writer.(http.Flusher).Flush()
		<-request.Context().Done()
	}))
	defer server.Close()
	client := &Client{BaseURL: server.URL, PAT: "test", HTTP: &http.Client{Timeout: 10 * time.Millisecond}}
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	received := false
	_ = client.Wakeups(ctx, "project-test", "instance-test", func(raw json.RawMessage) error {
		received = string(raw) == `{"workflow_id":"workflow-test"}`
		return nil
	})
	if !received {
		t.Fatal("wake-up stream ended at the configured request timeout")
	}
}

func TestTaskEnvironmentDoesNotExposeWorkerPAT(t *testing.T) {
	environment := mergeEnvironment(
		[]string{"PATH=/bin", "LOOM_PAT=worker-secret", "LOOM_DATABASE_URL=postgres://secret", "LOOM_DATA_DIR=/secret"},
		map[string]string{"TASK_VALUE": "visible", "LOOM_PAT": "workflow-secret", "LOOM_DATABASE_URL": "workflow-dsn", "LOOM_DATA_DIR": "workflow-data"},
	)
	for _, entry := range environment {
		if strings.HasPrefix(entry, "LOOM_PAT=") || strings.HasPrefix(entry, "LOOM_DATABASE_URL=") || strings.HasPrefix(entry, "LOOM_DATA_DIR=") {
			t.Fatalf("worker credential was inherited by task process: %q", entry)
		}
	}
	if !containsEnvironment(environment, "PATH=/bin") || !containsEnvironment(environment, "TASK_VALUE=visible") {
		t.Fatalf("ordinary task environment was not preserved: %v", environment)
	}
}

func containsEnvironment(environment []string, expected string) bool {
	for _, entry := range environment {
		if entry == expected {
			return true
		}
	}
	return false
}
