package contract

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"strings"
	"testing"
)

func boolPointer(value bool) *bool    { return &value }
func int64Pointer(value int64) *int64 { return &value }

func passingEvents(rule string) []TraceEvent {
	assignmentAndClaim := func(suffix string) []TraceEvent {
		return []TraceEvent{
			{Kind: "assignment", ProjectID: "project-" + suffix, TaskID: "task-" + suffix, DispatchID: "dispatch-" + suffix, Generation: 1},
			{Kind: "claim", Outcome: OutcomeAccepted, ProjectID: "project-" + suffix, TaskID: "task-" + suffix, DispatchID: "dispatch-" + suffix, Generation: 1, AttemptID: "attempt-" + suffix, LeaseID: "lease-" + suffix, ResourceID: "resource-" + suffix},
		}
	}
	switch rule {
	case "dispatch_binding":
		return assignmentAndClaim(rule)
	case "lease_unique":
		return assignmentAndClaim(rule)
	case "start_claim_order":
		events := assignmentAndClaim(rule)
		return append(events, TraceEvent{Kind: "start", Outcome: OutcomeAccepted, AttemptID: "attempt-" + rule, LeaseID: "lease-" + rule})
	case "subscription_dispatch_separation":
		events := assignmentAndClaim(rule)
		end := TraceEvent{Kind: "subscription_end", DispatchID: "dispatch-" + rule, DispatchStatus: "offered"}
		return []TraceEvent{end, events[0], events[1]}
	case "revocation_replay_denied":
		return []TraceEvent{{Kind: "credential_revoked", CredentialID: "credential-a"}, {Kind: "submit", CredentialID: "credential-a", Outcome: OutcomeDenied}}
	case "receipt_scope":
		return []TraceEvent{
			{Kind: "receipt", OwnerID: "owner", ProjectID: "project", CredentialID: "credential", GrantBinding: "grant-v1", InstanceID: "instance-1", Operation: "submit", OperationScope: "task", TaskID: "task", IdempotencyKey: "key", RequestSHA256: "sha-a", ReceiptID: "receipt-a", Outcome: OutcomeAccepted},
			{Kind: "receipt", OwnerID: "owner", ProjectID: "project", CredentialID: "credential", GrantBinding: "grant-v1", InstanceID: "instance-1", Operation: "submit", OperationScope: "task", TaskID: "task", IdempotencyKey: "key", RequestSHA256: "sha-a", ReceiptID: "receipt-a", Outcome: OutcomeAccepted},
			{Kind: "receipt", OwnerID: "owner", ProjectID: "project", CredentialID: "credential", GrantBinding: "grant-v1", InstanceID: "instance-1", Operation: "submit", OperationScope: "task", TaskID: "task", IdempotencyKey: "key", RequestSHA256: "sha-b", ReceiptID: "", Outcome: OutcomeConflict},
		}
	case "grant_generation":
		return []TraceEvent{{Kind: "grant_reauthorized", GrantID: "grant-1", PreviousGrantID: "grant-1", PreviousGeneration: 4, Generation: 5, PreviousStatus: "revoked", Status: "active", Outcome: OutcomeAccepted}}
	case "yield_consumed_once":
		return []TraceEvent{{Kind: "resume", Outcome: OutcomeAccepted, YieldID: "yield-1"}}
	case "manifest_current":
		return []TraceEvent{{Kind: "parent_result", Outcome: OutcomeAccepted, ManifestSHA256: "manifest-a", CurrentManifest: "manifest-a"}}
	case "stale_result_excluded":
		return []TraceEvent{{Kind: "manifest_item", Stale: true, Outcome: OutcomeDenied, RoundID: "round-1", CurrentRoundID: "round-2"}}
	case "round_isolation":
		return []TraceEvent{{Kind: "manifest_item", Stale: false, Outcome: OutcomeDenied, RoundID: "round-1", CurrentRoundID: "round-2"}}
	case "drift_blocks_promotion":
		return []TraceEvent{{Kind: "git_cas", ExpectedOID: "oid-a", ObservedOID: "oid-third", Outcome: OutcomeBlocked}}
	case "external_write_once":
		return []TraceEvent{{Kind: "external_write", IntentID: "intent-" + rule, ExpectedOID: "oid-old", NewOID: "oid-new", RecoveryEpoch: "epoch-1", Generation: 2, Fence: 3, RoundID: "round-1", ManifestSHA256: "manifest-a"}}
	case "intent_fenced":
		return []TraceEvent{{Kind: "external_write", IntentID: "intent-" + rule, ExpectedOID: "oid-old", NewOID: "oid-new", RecoveryEpoch: "epoch-1", Generation: 2, Fence: 3, RoundID: "round-1", ManifestSHA256: "manifest-a"}}
	case "ref_scope_acl":
		return []TraceEvent{{Kind: "ref_write", PrincipalRole: "child", RefScope: "parent", Outcome: OutcomeDenied}}
	case "remote_cas":
		return []TraceEvent{{Kind: "git_cas", ExpectedOID: "oid-old", ObservedOID: "oid-old", NewOID: "oid-new", Outcome: OutcomeAccepted}}
	case "slot_quarantine":
		return []TraceEvent{{Kind: "claim", ResourceID: "slot-1", TaskID: "task-old", LeaseID: "lease-old", Outcome: OutcomeAccepted}, {Kind: "slot", ResourceID: "slot-1", Status: "quarantine", PhysicalRunning: true}, {Kind: "claim", ResourceID: "slot-1", TaskID: "task-new", Outcome: OutcomeDenied}}
	case "stale_attempt_denied":
		return []TraceEvent{{Kind: "operation", Generation: 3, CurrentGeneration: 4, Fence: 7, CurrentFence: 8, Outcome: OutcomeDenied}}
	case "unknown_budget_held":
		return []TraceEvent{{Kind: "budget", ResourceID: "budget-1", Status: "unknown", ReservedUnits: 4}}
	case "pitr_no_resurrection":
		return []TraceEvent{{Kind: "restore", PreviousEpoch: "epoch-old", RecoveryEpoch: "epoch-new"}, {Kind: "permit_use", RecoveryEpoch: "epoch-old", Outcome: OutcomeDenied}}
	case "unknown_effect_blocked":
		return []TraceEvent{{Kind: "effect_retry", Status: "unknown", Outcome: OutcomeBlocked}}
	case "sequence_strict":
		return []TraceEvent{{Kind: "event", Stream: "owner-1", Seq: 8}, {Kind: "event", Stream: "owner-1", Seq: 9}}
	case "input_head_match":
		return []TraceEvent{{Kind: "result_publish", Outcome: OutcomeAccepted, InputSHA256: "input-a", CurrentInputSHA256: "input-a", InputOID: "oid-a", HeadOID: "oid-a"}}
	case "exit0_not_sufficient":
		return []TraceEvent{{Kind: "exit", ExitCode: 0, ResultCount: 0, Status: "failed", Outcome: OutcomeDenied}}
	case "capability_mismatch_no_call":
		return []TraceEvent{{Kind: "capability", CapabilityPresent: boolPointer(false), TypeMatches: boolPointer(true), Calls: 0, Outcome: OutcomeDenied}}
	case "artifact_pages":
		content := []byte("abcdef")
		totalHash := sha256.Sum256(content)
		firstHash := sha256.Sum256(content[:3])
		secondHash := sha256.Sum256(content[3:])
		return []TraceEvent{
			{Kind: "artifact_page", ResourceID: "artifact-1", Offset: 0, NextOffset: int64Pointer(3), Data: content[:3], ChunkSHA256: hex.EncodeToString(firstHash[:]), TotalSize: int64(len(content)), TotalSHA256: hex.EncodeToString(totalHash[:])},
			{Kind: "artifact_page", ResourceID: "artifact-1", Offset: 3, Data: content[3:], ChunkSHA256: hex.EncodeToString(secondHash[:]), TotalSize: int64(len(content)), TotalSHA256: hex.EncodeToString(totalHash[:])},
		}
	case "graph_limits":
		return []TraceEvent{{Kind: "graph_edit", RoundNodes: 9, WorkflowNodes: 9, Depth: 1, Outcome: OutcomeDenied}}
	case "pointer_generation_consistent":
		return []TraceEvent{{Kind: "task_pointer", Generation: 5, CurrentGeneration: 5, Outcome: OutcomeAccepted}, {Kind: "result_pointer", Generation: 4, CurrentGeneration: 5, Outcome: OutcomeDenied}}
	default:
		panic("unimplemented passing trace for rule " + rule)
	}
}

func TestAllTwentyHardScenariosReplayPassingTrace(t *testing.T) {
	manifest, err := LoadManifest()
	if err != nil {
		t.Fatal(err)
	}
	for _, scenario := range manifest.Scenarios {
		t.Run(scenario.ID, func(t *testing.T) {
			var events []TraceEvent
			for _, rule := range scenario.Rules {
				events = append(events, passingEvents(rule)...)
			}
			if violations := Replay(manifest, scenario.ID, events); len(violations) != 0 {
				t.Fatalf("passing reference trace rejected: %+v", violations)
			}
		})
	}
}

func TestReplayRejectsContractViolations(t *testing.T) {
	manifest, err := LoadManifest()
	if err != nil {
		t.Fatal(err)
	}
	checks := []struct {
		name string
		id   string
		rule string
		bad  func([]TraceEvent) []TraceEvent
	}{
		{"cross-task dispatch claim", "A1", "dispatch_binding", func(events []TraceEvent) []TraceEvent { events[len(events)-1].TaskID = "other-task"; return events }},
		{"two leases", "A4", "lease_unique", func(events []TraceEvent) []TraceEvent {
			e := events[len(events)-1]
			e.LeaseID = "second-lease"
			return append(events, e)
		}},
		{"same task on two resources", "A4", "lease_unique", func(events []TraceEvent) []TraceEvent {
			e := events[len(events)-1]
			e.ResourceID = "other-resource"
			e.LeaseID = "second-lease"
			return append(events, e)
		}},
		{"same lease rebound to another resource", "A4", "lease_unique", func(events []TraceEvent) []TraceEvent {
			e := events[len(events)-1]
			e.ResourceID = "other-resource"
			return append(events, e)
		}},
		{"resume replay", "B1", "yield_consumed_once", func(events []TraceEvent) []TraceEvent { return append(events, events[0]) }},
		{"wrong manifest", "B2", "manifest_current", func(events []TraceEvent) []TraceEvent { events[0].CurrentManifest = "new-manifest"; return events }},
		{"write repeated", "B5", "external_write_once", func(events []TraceEvent) []TraceEvent { return append(events, events[0]) }},
		{"old generation accepted", "C2", "stale_attempt_denied", func(events []TraceEvent) []TraceEvent { events[0].Outcome = OutcomeAccepted; return events }},
		{"non-monotonic events", "C6", "sequence_strict", func(events []TraceEvent) []TraceEvent { events[1].Seq = events[0].Seq; return events }},
		{"wrong head", "D1", "input_head_match", func(events []TraceEvent) []TraceEvent { events[0].HeadOID = "oid-other"; return events }},
		{"pointer generation mismatch", "B2", "pointer_generation_consistent", func(events []TraceEvent) []TraceEvent { events[0].Generation--; return events }},
		{"capability called", "D2", "capability_mismatch_no_call", func(events []TraceEvent) []TraceEvent { events[0].Calls = 1; return events }},
		{"page gap", "D3", "artifact_pages", func(events []TraceEvent) []TraceEvent { events[1].Offset++; return events }},
	}
	for _, check := range checks {
		t.Run(check.name, func(t *testing.T) {
			events := passingEvents(check.rule)
			violations := Replay(manifest, check.id, check.bad(events))
			found := false
			for _, violation := range violations {
				found = found || violation.Rule == check.rule
			}
			if !found {
				t.Fatalf("mutated trace passed: %+v", violations)
			}
		})
	}
}

func TestDecodeTraceRejectsUnknownFieldsAndMalformedLines(t *testing.T) {
	for _, input := range []string{
		`{"kind":"claim","private_new_field":true}`,
		`{"kind":"claim"} trailing`,
		`{"kind":1}`,
	} {
		if _, err := DecodeTrace(strings.NewReader(input)); err == nil {
			t.Errorf("DecodeTrace(%q) succeeded", input)
		}
	}
	if events, err := DecodeTrace(strings.NewReader("\n {\"kind\":\"event\"}\n")); err != nil || len(events) != 1 {
		t.Fatalf("valid trace decode = %v, %v", events, err)
	}
}

func TestTraceEventJSONRoundTrip(t *testing.T) {
	input := TraceEvent{Kind: "artifact_page", ResourceID: "artifact-1", Data: []byte("bytes"), NextOffset: int64Pointer(5)}
	encoded, err := json.Marshal(input)
	if err != nil {
		t.Fatal(err)
	}
	var got TraceEvent
	if err := json.Unmarshal(encoded, &got); err != nil {
		t.Fatal(err)
	}
	if got.Kind != input.Kind || string(got.Data) != string(input.Data) || got.NextOffset == nil || *got.NextOffset != 5 {
		t.Fatalf("trace round trip = %+v", got)
	}
}
