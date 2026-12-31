package main

import (
	"bytes"
	"strings"
	"testing"
)

func TestRunProducesMechanicalPassAndFailureVerdicts(t *testing.T) {
	valid := strings.Join([]string{
		`{"kind":"assignment","outcome":"accepted","dispatch_status":"offered","owner_id":"o","workflow_id":"w","agent_id":"a","instance_id":"i","instance_generation":1,"recovery_epoch":"e","credential_id":"c","grant_binding":"g","project_id":"project-a","task_id":"task-a","dispatch_id":"dispatch-a","generation":1}`,
		`{"kind":"claim","outcome":"accepted","owner_id":"o","workflow_id":"w","agent_id":"a","instance_id":"i","instance_generation":1,"recovery_epoch":"e","credential_id":"c","grant_binding":"g","project_id":"project-a","task_id":"task-a","dispatch_id":"dispatch-a","generation":1,"attempt_id":"attempt-a","lease_id":"lease-a","resource_id":"resource-a"}`,
		`{"kind":"start","outcome":"accepted","attempt_id":"attempt-a","lease_id":"lease-a"}`,
	}, "\n")
	var output, diagnostics bytes.Buffer
	if status := run([]string{"A1"}, strings.NewReader(valid), &output, &diagnostics); status != 0 {
		t.Fatalf("valid trace exit=%d stderr=%s stdout=%s", status, diagnostics.String(), output.String())
	}
	if !strings.Contains(output.String(), `"passed": true`) {
		t.Fatalf("valid trace did not produce a passing verdict: %s", output.String())
	}

	output.Reset()
	diagnostics.Reset()
	invalid := strings.Replace(valid, `"task_id":"task-a","dispatch_id":"dispatch-a"`, `"task_id":"other-task","dispatch_id":"dispatch-a"`, 1)
	if status := run([]string{"A1"}, strings.NewReader(invalid), &output, &diagnostics); status != 1 {
		t.Fatalf("invalid trace exit=%d stderr=%s stdout=%s", status, diagnostics.String(), output.String())
	}
	if !strings.Contains(output.String(), "dispatch_binding") {
		t.Fatalf("invalid trace did not name its failed contract: %s", output.String())
	}
}

func TestRunRejectsMissingScenarioAndMalformedTrace(t *testing.T) {
	var output, diagnostics bytes.Buffer
	if status := run(nil, strings.NewReader(""), &output, &diagnostics); status != 2 {
		t.Fatalf("missing scenario exit=%d, want usage error", status)
	}
	output.Reset()
	diagnostics.Reset()
	if status := run([]string{"A1"}, strings.NewReader(`{"kind":true}`), &output, &diagnostics); status != 2 {
		t.Fatalf("malformed trace exit=%d, want input error", status)
	}
}
