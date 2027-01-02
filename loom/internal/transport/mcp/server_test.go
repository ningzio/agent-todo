package mcp

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/ningzio/agent-todo/loom/internal/hub"
	"github.com/ningzio/agent-todo/loom/model"
)

func TestToolDefinitionsAreScopeFiltered(t *testing.T) {
	definitions := definitionsFor([]string{"workflow.read", "task.submit"})
	got := map[string]bool{}
	for _, definition := range definitions {
		got[definition.Name] = true
		if definition.InputSchema["type"] != "object" || definition.InputSchema["additionalProperties"] != false {
			t.Errorf("tool %q has an unsafe or invalid input schema", definition.Name)
		}
	}
	if !got["workflow_get"] || !got["workflow_wait"] || !got["task_submit"] {
		t.Fatalf("scope intersection omitted expected tools: %v", got)
	}
	for _, name := range []string{"workflow_create", "task_claim", "token_create", "artifact_write_chunk"} {
		if got[name] {
			t.Errorf("tool %q escaped scope filtering", name)
		}
	}
	if initializeInstructions == "" || len(initializeInstructions) > 500 {
		t.Fatalf("initialize instructions are missing or unexpectedly long (%d bytes)", len(initializeInstructions))
	}
}

func TestToolRegistryUsesUniqueNamesAndValidSchemas(t *testing.T) {
	seen := make(map[string]bool)
	for _, descriptor := range toolRegistry {
		if descriptor.Name == "" || descriptor.Scope == "" || seen[descriptor.Name] {
			t.Fatalf("invalid or duplicate tool descriptor: %+v", descriptor)
		}
		seen[descriptor.Name] = true
		encoded, err := json.Marshal(descriptor.InputSchema)
		if err != nil {
			t.Fatalf("marshal schema for %s: %v", descriptor.Name, err)
		}
		var decoded map[string]any
		if err := json.Unmarshal(encoded, &decoded); err != nil || decoded["type"] != "object" {
			t.Fatalf("tool %s has invalid JSON schema: %s (%v)", descriptor.Name, encoded, err)
		}
	}
	if len(toolRegistry) < 25 {
		t.Fatalf("expected core Loom tool coverage, got %d descriptors", len(toolRegistry))
	}
}

func TestForeignCredentialCannotCloseAnotherSession(t *testing.T) {
	server := New(context.Background(), nil)
	sess := &session{id: "session-id", tokenID: "token-a", ownerID: "owner", agentID: "agent", credentialID: "credential-a", credentialVersion: 1, closed: make(chan struct{})}
	server.sessions[sess.id] = sess
	request := httptest.NewRequest(http.MethodPost, endpointPath, nil)
	request.Header.Set("Mcp-Session-Id", sess.id)
	writer := httptest.NewRecorder()

	if _, valid := server.requireSession(writer, request, hubPrincipal("token-b", "credential-b")); valid {
		t.Fatal("foreign credential reused another session")
	}
	if writer.Code != http.StatusNotFound {
		t.Fatalf("mismatched session status = %d", writer.Code)
	}
	select {
	case <-sess.closed:
		t.Fatal("mismatched credential closed a different session")
	default:
	}
}

func hubPrincipal(tokenID, credentialID string) hub.Principal {
	return hub.Principal{TokenID: model.ID(tokenID), OwnerID: "owner", AgentID: "agent", CredentialID: model.ID(credentialID), CredentialVersion: 1}
}
