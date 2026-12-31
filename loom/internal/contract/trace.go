package contract

import (
	"bufio"
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"slices"
	"strings"
)

const (
	OutcomeAccepted = "accepted"
	OutcomeDenied   = "denied"
	OutcomeBlocked  = "blocked"
	OutcomeConflict = "idempotency_conflict"
)

var supportedRules = []string{
	"dispatch_binding", "lease_unique", "start_claim_order", "subscription_dispatch_separation",
	"revocation_replay_denied", "receipt_scope", "grant_generation", "yield_consumed_once",
	"manifest_current", "stale_result_excluded", "round_isolation", "drift_blocks_promotion",
	"external_write_once", "intent_fenced", "ref_scope_acl", "remote_cas", "slot_quarantine",
	"stale_attempt_denied", "unknown_budget_held", "pitr_no_resurrection", "unknown_effect_blocked",
	"sequence_strict", "input_head_match", "exit0_not_sufficient", "capability_mismatch_no_call",
	"artifact_pages", "graph_limits", "pointer_generation_consistent",
}

// TraceEvent is the normalized evidence envelope accepted by the replay tool.
// Evidence can be produced by an implementation adapter without importing this
// package into the implementation itself.
type TraceEvent struct {
	AgentID            string `json:"agent_id,omitempty"`
	WorkflowID         string `json:"workflow_id,omitempty"`
	InstanceGeneration int64  `json:"instance_generation,omitempty"`
	PermitID           string `json:"permit_id,omitempty"`
	Consumed           bool   `json:"consumed,omitempty"`
	ArtifactVersion    string `json:"artifact_version,omitempty"`
	RepoID             string `json:"repo_id,omitempty"`
	Seq                uint64 `json:"seq,omitempty"`
	Stream             string `json:"stream,omitempty"`
	Kind               string `json:"kind"`
	Outcome            string `json:"outcome,omitempty"`
	Status             string `json:"status,omitempty"`
	ProjectID          string `json:"project_id,omitempty"`
	OwnerID            string `json:"owner_id,omitempty"`
	TaskID             string `json:"task_id,omitempty"`
	DispatchID         string `json:"dispatch_id,omitempty"`
	AttemptID          string `json:"attempt_id,omitempty"`
	LeaseID            string `json:"lease_id,omitempty"`
	CredentialID       string `json:"credential_id,omitempty"`
	GrantBinding       string `json:"grant_binding,omitempty"`
	InstanceID         string `json:"instance_id,omitempty"`
	Operation          string `json:"operation,omitempty"`
	OperationScope     string `json:"operation_scope,omitempty"`
	IdempotencyKey     string `json:"idempotency_key,omitempty"`
	RequestSHA256      string `json:"request_sha256,omitempty"`
	ReceiptID          string `json:"receipt_id,omitempty"`
	ResourceID         string `json:"resource_id,omitempty"`
	YieldID            string `json:"yield_id,omitempty"`
	Generation         int64  `json:"generation,omitempty"`
	CurrentGeneration  int64  `json:"current_generation,omitempty"`
	PreviousGeneration int64  `json:"previous_generation,omitempty"`
	GrantID            string `json:"grant_id,omitempty"`
	PreviousGrantID    string `json:"previous_grant_id,omitempty"`
	PreviousStatus     string `json:"previous_status,omitempty"`
	Fence              int64  `json:"fence,omitempty"`
	CurrentFence       int64  `json:"current_fence,omitempty"`
	RoundID            string `json:"round_id,omitempty"`
	CurrentRoundID     string `json:"current_round_id,omitempty"`
	ManifestSHA256     string `json:"manifest_sha256,omitempty"`
	CurrentManifest    string `json:"current_manifest_sha256,omitempty"`
	InputSHA256        string `json:"input_sha256,omitempty"`
	CurrentInputSHA256 string `json:"current_input_sha256,omitempty"`
	InputOID           string `json:"input_oid,omitempty"`
	HeadOID            string `json:"head_oid,omitempty"`
	ExpectedOID        string `json:"expected_oid,omitempty"`
	ObservedOID        string `json:"observed_oid,omitempty"`
	NewOID             string `json:"new_oid,omitempty"`
	IntentID           string `json:"intent_id,omitempty"`
	RecoveryEpoch      string `json:"recovery_epoch,omitempty"`
	PreviousEpoch      string `json:"previous_epoch,omitempty"`
	Ref                string `json:"ref,omitempty"`
	RefScope           string `json:"ref_scope,omitempty"`
	PrincipalRole      string `json:"principal_role,omitempty"`
	DispatchStatus     string `json:"dispatch_status,omitempty"`
	PhysicalRunning    bool   `json:"physical_running,omitempty"`
	ReservedUnits      int64  `json:"reserved_units,omitempty"`
	Calls              int    `json:"calls,omitempty"`
	CapabilityPresent  *bool  `json:"capability_present,omitempty"`
	TypeMatches        *bool  `json:"type_matches,omitempty"`
	ExplicitReuse      bool   `json:"explicit_reuse,omitempty"`
	Revalidated        bool   `json:"revalidated,omitempty"`
	Stale              bool   `json:"stale,omitempty"`
	Offset             int64  `json:"offset,omitempty"`
	NextOffset         *int64 `json:"next_offset,omitempty"`
	Data               []byte `json:"data,omitempty"`
	ChunkSHA256        string `json:"chunk_sha256,omitempty"`
	TotalSize          int64  `json:"total_size,omitempty"`
	TotalSHA256        string `json:"total_sha256,omitempty"`
	WorkflowNodes      int    `json:"workflow_nodes,omitempty"`
	RoundNodes         int    `json:"round_nodes,omitempty"`
	Depth              int    `json:"depth,omitempty"`
	ExitCode           int    `json:"exit_code,omitempty"`
	ResultCount        int    `json:"result_count,omitempty"`
}

// Violation is one deterministic replay finding.
type Violation struct {
	Scenario string `json:"scenario"`
	Rule     string `json:"rule"`
	Message  string `json:"message"`
}

// Replay mechanically evaluates a normalized trace against one hard scenario.
func Replay(manifest Manifest, scenarioID string, events []TraceEvent) []Violation {
	scenario, ok := manifest.Scenario(scenarioID)
	if !ok {
		return []Violation{{Scenario: scenarioID, Rule: "scenario", Message: "unknown scenario"}}
	}
	if len(events) == 0 {
		return []Violation{{Scenario: scenarioID, Rule: "trace", Message: "trace has no observations"}}
	}
	var violations []Violation
	for _, rule := range scenario.Rules {
		for _, message := range checkRule(rule, events) {
			violations = append(violations, Violation{Scenario: scenarioID, Rule: rule, Message: message})
		}
	}
	return violations
}

// DecodeTrace reads one strict JSON object per line and rejects unknown fields.
func DecodeTrace(reader io.Reader) ([]TraceEvent, error) {
	scanner := bufio.NewScanner(reader)
	scanner.Buffer(make([]byte, 64*1024), 2*1024*1024)
	var events []TraceEvent
	for line := 1; scanner.Scan(); line++ {
		data := bytes.TrimSpace(scanner.Bytes())
		if len(data) == 0 {
			continue
		}
		decoder := json.NewDecoder(bytes.NewReader(data))
		decoder.DisallowUnknownFields()
		var event TraceEvent
		if err := decoder.Decode(&event); err != nil {
			return nil, fmt.Errorf("decode trace line %d: %w", line, err)
		}
		if err := decoder.Decode(new(any)); err != io.EOF {
			return nil, fmt.Errorf("trace line %d has trailing data", line)
		}
		if strings.TrimSpace(event.Kind) == "" {
			return nil, fmt.Errorf("trace line %d has no kind", line)
		}
		events = append(events, event)
	}
	if err := scanner.Err(); err != nil {
		return nil, fmt.Errorf("read trace: %w", err)
	}
	return events, nil
}

func checkRule(rule string, events []TraceEvent) []string {
	switch rule {
	case "dispatch_binding":
		return checkDispatchBinding(events)
	case "lease_unique":
		return checkLeaseUnique(events)
	case "start_claim_order":
		return checkStartClaimOrder(events)
	case "subscription_dispatch_separation":
		return checkSubscriptionSeparation(events)
	case "revocation_replay_denied":
		return checkRevocationReplay(events)
	case "receipt_scope":
		return checkReceiptScope(events)
	case "grant_generation":
		return checkGrantGeneration(events)
	case "yield_consumed_once":
		return checkYieldOnce(events)
	case "manifest_current":
		return checkManifestCurrent(events)
	case "stale_result_excluded":
		return checkStaleResult(events)
	case "round_isolation":
		return checkRoundIsolation(events)
	case "drift_blocks_promotion":
		return checkDrift(events)
	case "external_write_once":
		return checkWriteOnce(events)
	case "intent_fenced":
		return checkIntentFenced(events)
	case "ref_scope_acl":
		return checkRefScope(events)
	case "remote_cas":
		return checkRemoteCAS(events)
	case "slot_quarantine":
		return checkSlotQuarantine(events)
	case "stale_attempt_denied":
		return checkStaleAttempt(events)
	case "unknown_budget_held":
		return checkUnknownBudget(events)
	case "pitr_no_resurrection":
		return checkPITR(events)
	case "unknown_effect_blocked":
		return checkUnknownEffect(events)
	case "sequence_strict":
		return checkSequence(events)
	case "input_head_match":
		return checkInputHead(events)
	case "exit0_not_sufficient":
		return checkExitWithoutResult(events)
	case "capability_mismatch_no_call":
		return checkCapability(events)
	case "artifact_pages":
		return checkArtifactPages(events)
	case "graph_limits":
		return checkGraphLimits(events)
	case "pointer_generation_consistent":
		return checkPointerGeneration(events)
	default:
		return []string{"rule is not supported"}
	}
}

func checkDispatchBinding(events []TraceEvent) []string {
	assignments := make(map[string]TraceEvent)
	claims := 0
	var failures []string
	for _, event := range events {
		if event.Kind == "assignment" {
			if _, seen := assignments[event.DispatchID]; seen {
				failures = append(failures, "duplicate dispatch identity")
				continue
			}
			assignments[event.DispatchID] = event
		}
		if event.Kind != "claim" {
			continue
		}
		claims++
		assignment, ok := assignments[event.DispatchID]
		if ok && event.Outcome == OutcomeAccepted {
			if assignment.Outcome != OutcomeAccepted {
				failures = append(failures, fmt.Sprintf("claim accepted with assignment outcome %q, want accepted", assignment.Outcome))
			}
			if assignment.DispatchStatus != "offered" {
				failures = append(failures, fmt.Sprintf("claim accepted with assignment status %q, want offered", assignment.DispatchStatus))
			}
		}
		matches := ok && event.DispatchID != "" && event.Generation > 0 && event.InstanceGeneration > 0 &&
			assignment.Generation == event.Generation && assignment.InstanceGeneration == event.InstanceGeneration &&
			event.OwnerID != "" && assignment.OwnerID == event.OwnerID &&
			event.ProjectID != "" && assignment.ProjectID == event.ProjectID &&
			event.WorkflowID != "" && assignment.WorkflowID == event.WorkflowID &&
			event.TaskID != "" && assignment.TaskID == event.TaskID &&
			event.AgentID != "" && assignment.AgentID == event.AgentID &&
			event.InstanceID != "" && assignment.InstanceID == event.InstanceID &&
			event.RecoveryEpoch != "" && assignment.RecoveryEpoch == event.RecoveryEpoch &&
			event.CredentialID != "" && assignment.CredentialID == event.CredentialID &&
			event.GrantBinding != "" && assignment.GrantBinding == event.GrantBinding
		if event.Outcome == OutcomeAccepted && !matches {
			failures = append(failures, fmt.Sprintf("claim for task %q accepted without its exact dispatch binding", event.TaskID))
		}
		if ok && !matches && event.Outcome == OutcomeAccepted {
			failures = append(failures, "mismatched dispatch was accepted")
		}
	}
	if claims == 0 {
		failures = append(failures, "trace has no claim observation")
	}
	return failures
}

func matchesStop(ack, held TraceEvent) bool {
	return ack.Outcome == OutcomeAccepted && ack.ResourceID != "" && ack.ResourceID == held.ResourceID &&
		ack.AttemptID != "" && ack.AttemptID == held.AttemptID && ack.InstanceID != "" && ack.InstanceID == held.InstanceID &&
		ack.InstanceGeneration > 0 && ack.InstanceGeneration == held.InstanceGeneration && (ack.LeaseID == "" || ack.LeaseID == held.LeaseID)
}

func checkLeaseUnique(events []TraceEvent) []string {
	activeByResource := make(map[string]TraceEvent)
	activeByTask := make(map[string]TraceEvent)
	activeByLease := make(map[string]TraceEvent)
	claims := 0
	var failures []string
	for _, event := range events {
		resource := event.ResourceID
		if resource == "" {
			resource = event.TaskID
		}
		if event.Kind == "lease_released" || event.Kind == "stop_ack" {
			lease, ok := activeByResource[resource]
			if event.LeaseID != "" {
				lease, ok = activeByLease[event.LeaseID]
			}
			if ok && (event.Kind == "stop_ack" && matchesStop(event, lease) || event.Kind == "lease_released" && event.LeaseID != "" && event.LeaseID == lease.LeaseID) {
				delete(activeByResource, lease.ResourceID)
				delete(activeByTask, lease.TaskID)
				delete(activeByLease, lease.LeaseID)
			}
			continue
		}
		if event.Kind != "claim" || event.Outcome != OutcomeAccepted {
			continue
		}
		claims++
		if event.LeaseID == "" || resource == "" || event.TaskID == "" {
			failures = append(failures, "accepted claim lacks task, resource, or lease identity")
			continue
		}
		event.ResourceID = resource
		if previous, ok := activeByResource[resource]; ok && (previous.LeaseID != event.LeaseID || previous.TaskID != event.TaskID) {
			failures = append(failures, fmt.Sprintf("resource %q has overlapping leases %q and %q", resource, previous.LeaseID, event.LeaseID))
		}
		if previous, ok := activeByTask[event.TaskID]; ok && (previous.LeaseID != event.LeaseID || previous.ResourceID != resource) {
			failures = append(failures, fmt.Sprintf("task %q has overlapping or rebound leases %q and %q", event.TaskID, previous.LeaseID, event.LeaseID))
		}
		if previous, ok := activeByLease[event.LeaseID]; ok && (previous.TaskID != event.TaskID || previous.ResourceID != resource) {
			failures = append(failures, fmt.Sprintf("lease %q was rebound to task %q or resource %q", event.LeaseID, event.TaskID, resource))
		}
		activeByResource[resource] = event
		activeByTask[event.TaskID] = event
		activeByLease[event.LeaseID] = event
	}
	if claims == 0 {
		failures = append(failures, "trace has no accepted claim")
	}
	return failures
}

func checkStartClaimOrder(events []TraceEvent) []string {
	claimed := make(map[string]string)
	byAttempt, byLease := map[string]bool{}, map[string]bool{}
	starts := 0
	var failures []string
	for _, event := range events {
		if event.Kind == "claim" && event.Outcome == OutcomeAccepted {
			claimed[event.AttemptID] = event.LeaseID
		}
		if event.Kind == "start" && event.Outcome == OutcomeAccepted {
			starts++
			if byAttempt[event.AttemptID] || byLease[event.LeaseID] {
				failures = append(failures, "duplicate Start for attempt or lease")
			}
			byAttempt[event.AttemptID], byLease[event.LeaseID] = true, true
			if lease, ok := claimed[event.AttemptID]; !ok || event.AttemptID == "" || lease == "" || lease != event.LeaseID {
				failures = append(failures, "Start accepted without the matching successful claim")
			}
		}
	}
	if starts == 0 {
		failures = append(failures, "trace has no accepted Start")
	}
	return failures
}

func checkSubscriptionSeparation(events []TraceEvent) []string {
	ended := make(map[string]bool)
	claims := 0
	var failures []string
	for _, event := range events {
		if event.Kind == "subscription_end" {
			ended[event.DispatchID] = true
			if event.DispatchStatus != "" && event.DispatchStatus != "offered" && event.DispatchStatus != "claimed" {
				failures = append(failures, "subscription end mutated independent dispatch state")
			}
		}
		if event.Kind == "claim" && event.Outcome == OutcomeAccepted && ended[event.DispatchID] {
			claims++
		}
	}
	if len(ended) == 0 || claims == 0 {
		failures = append(failures, "trace does not show ended subscription and later legal manual claim")
	}
	return failures
}

func checkRevocationReplay(events []TraceEvent) []string {
	revoked := make(map[string]bool)
	replays := 0
	var failures []string
	for _, event := range events {
		if event.Kind == "credential_revoked" {
			revoked[event.CredentialID] = true
		}
		if event.Kind != "claim" && event.Kind != "submit" && event.Kind != "operation" && event.Kind != "receipt" {
			continue
		}
		if !revoked[event.CredentialID] {
			continue
		}
		replays++
		if event.Outcome == OutcomeAccepted {
			failures = append(failures, "operation was accepted after credential revocation")
		}
	}
	if len(revoked) == 0 || replays == 0 {
		failures = append(failures, "trace lacks revocation and post-revocation replay")
	}
	return failures
}

func checkReceiptScope(events []TraceEvent) []string {
	type receipt struct{ digest, id, outcome string }
	seen := make(map[string]receipt)
	duplicates := 0
	conflicts := 0
	var failures []string
	for _, event := range events {
		if event.Kind != "receipt" {
			continue
		}
		if event.CredentialID == "" || event.Operation == "" || event.IdempotencyKey == "" || event.RequestSHA256 == "" {
			failures = append(failures, "receipt observation lacks credential, operation, key, or request digest")
			continue
		}
		key := strings.Join([]string{event.OwnerID, event.ProjectID, event.CredentialID, event.GrantBinding, event.InstanceID, event.Operation, event.OperationScope, event.TaskID, event.IdempotencyKey}, "\x00")
		current := receipt{digest: event.RequestSHA256, id: event.ReceiptID, outcome: event.Outcome}
		if previous, ok := seen[key]; ok {
			if previous.digest == current.digest {
				duplicates++
				if previous.id != current.id || previous.outcome != current.outcome {
					failures = append(failures, "same scoped receipt replay changed its identity or outcome")
				}
			} else {
				conflicts++
				if current.outcome != OutcomeConflict {
					failures = append(failures, "same scoped key with a different digest was not rejected as a conflict")
				}
			}
		} else {
			seen[key] = current
		}
	}
	if duplicates == 0 || conflicts == 0 {
		failures = append(failures, "trace must show both an idempotent replay and a same-key digest conflict")
	}
	return failures
}

func checkGrantGeneration(events []TraceEvent) []string {
	found := false
	var failures []string
	for _, event := range events {
		if event.Kind != "grant_reauthorized" {
			continue
		}
		found = true
		if event.GrantID == "" || event.GrantID != event.PreviousGrantID || event.Generation <= event.PreviousGeneration || event.PreviousStatus != "revoked" || event.Status != "active" || event.Outcome != OutcomeAccepted {
			failures = append(failures, "grant reauthorization did not preserve identity and advance generation")
		}
	}
	if !found {
		failures = append(failures, "trace has no grant reauthorization observation")
	}
	return failures
}

func checkYieldOnce(events []TraceEvent) []string {
	count := make(map[string]int)
	var failures []string
	for _, event := range events {
		if event.Kind != "resume" || event.Outcome != OutcomeAccepted {
			continue
		}
		if event.YieldID == "" {
			failures = append(failures, "accepted resume lacks yield identity")
			continue
		}
		count[event.YieldID]++
		if count[event.YieldID] > 1 {
			failures = append(failures, fmt.Sprintf("yield %q was consumed more than once", event.YieldID))
		}
	}
	if len(count) == 0 {
		failures = append(failures, "trace has no accepted resume")
	}
	return failures
}

func checkManifestCurrent(events []TraceEvent) []string {
	found := false
	var failures []string
	for _, event := range events {
		if event.Kind != "parent_result" && event.Kind != "integration_commit" && event.Kind != "event_snapshot" {
			continue
		}
		found = true
		if event.Outcome == OutcomeAccepted && (event.ManifestSHA256 == "" || event.ManifestSHA256 != event.CurrentManifest) {
			failures = append(failures, "accepted result or snapshot is not bound to the current manifest")
		}
	}
	if !found {
		failures = append(failures, "trace has no current-manifest observation")
	}
	return failures
}

func checkStaleResult(events []TraceEvent) []string {
	found := false
	var failures []string
	for _, event := range events {
		if event.Kind != "manifest_item" || !event.Stale {
			continue
		}
		found = true
		if event.Outcome == OutcomeAccepted {
			failures = append(failures, "stale child result entered the accepted manifest")
		}
	}
	if !found {
		failures = append(failures, "trace has no stale-result manifest check")
	}
	return failures
}

func checkRoundIsolation(events []TraceEvent) []string {
	found := false
	var failures []string
	for _, event := range events {
		if event.Kind != "manifest_item" || event.RoundID == event.CurrentRoundID {
			continue
		}
		found = true
		if event.Outcome == OutcomeAccepted && (!event.ExplicitReuse || !event.Revalidated) {
			failures = append(failures, "prior-round result reused without explicit selection and revalidation")
		}
	}
	if !found {
		failures = append(failures, "trace has no prior-round manifest check")
	}
	return failures
}

func checkDrift(events []TraceEvent) []string {
	found := false
	var failures []string
	for _, event := range events {
		if event.Kind != "git_cas" || event.ExpectedOID == event.ObservedOID {
			continue
		}
		found = true
		if event.Outcome != OutcomeBlocked && event.Outcome != OutcomeDenied {
			failures = append(failures, "third remote OID did not block conditional write")
		}
	}
	if !found {
		failures = append(failures, "trace has no remote drift observation")
	}
	return failures
}

func checkWriteOnce(events []TraceEvent) []string {
	deliveries := map[[3]string]bool{}
	writes := make(map[string]int)
	var failures []string
	for _, event := range events {
		if event.Kind != "external_write" {
			continue
		}
		if event.IntentID == "" || event.ExpectedOID == "" || event.NewOID == "" {
			failures = append(failures, "external write lacks durable intent or expected OID")
			continue
		}
		if event.RefScope == "delivery" {
			key := [3]string{event.RepoID, event.TaskID, event.ManifestSHA256}
			if event.RepoID == "" || event.TaskID == "" || event.ManifestSHA256 == "" || event.Ref == "" {
				failures = append(failures, "incomplete delivery identity")
			}
			if deliveries[key] {
				failures = append(failures, "second delivery for the same manifest")
			}
			deliveries[key] = true
		} else if event.RefScope != "child" && event.RefScope != "candidate" {
			failures = append(failures, "missing external ref scope")
		}
		writes[event.IntentID]++
		if writes[event.IntentID] > 1 {
			failures = append(failures, fmt.Sprintf("intent %q caused more than one external write", event.IntentID))
		}
	}
	if len(writes) == 0 {
		failures = append(failures, "trace has no external-write observation")
	}
	return failures
}

func checkIntentFenced(events []TraceEvent) []string {
	found := false
	var failures []string
	for _, event := range events {
		if event.Kind != "external_write" {
			continue
		}
		found = true
		if event.RecoveryEpoch == "" || event.Generation <= 0 || event.Fence <= 0 || event.RoundID == "" || (event.ManifestSHA256 == "" && event.InputSHA256 == "") {
			failures = append(failures, "external-write intent is missing epoch/fence/generation/round or source digest")
		}
	}
	if !found {
		failures = append(failures, "trace has no external-write intent")
	}
	return failures
}

func checkRefScope(events []TraceEvent) []string {
	found := false
	var failures []string
	for _, event := range events {
		if event.Kind != "ref_write" || event.PrincipalRole != "child" {
			continue
		}
		if event.RefScope == "parent" || event.RefScope == "delivery" || event.RefScope == "protected" {
			found = true
			if event.Outcome == OutcomeAccepted {
				failures = append(failures, "child principal wrote a parent or protected ref")
			}
		}
	}
	if !found {
		failures = append(failures, "trace has no denied child write to a protected ref")
	}
	return failures
}

func checkRemoteCAS(events []TraceEvent) []string {
	found := false
	var failures []string
	for _, event := range events {
		if event.Kind != "git_cas" {
			continue
		}
		if event.Outcome == OutcomeAccepted {
			found = true
			if event.ExpectedOID == "" || event.NewOID == "" {
				failures = append(failures, "successful remote write lacks exact expected and new OIDs")
			}
		}
		if event.ExpectedOID != "" && event.ObservedOID != "" && event.ObservedOID != event.ExpectedOID && event.Outcome == OutcomeAccepted {
			failures = append(failures, "remote CAS overwrote a changed OID")
		}
	}
	if !found {
		failures = append(failures, "trace has no successful exact-OID CAS")
	}
	return failures
}

func checkSlotQuarantine(events []TraceEvent) []string {
	blocked := map[string]TraceEvent{}
	allocations := map[string]TraceEvent{}
	blockedFound := false
	var failures []string
	for _, event := range events {
		if event.Kind == "claim" && event.Outcome == OutcomeAccepted {
			allocations[event.ResourceID] = event
		}
		if event.Kind == "slot" && (event.Status == "quarantine" || event.Status == "unknown" || event.Status == "occupied" && event.PhysicalRunning) {
			if _, held := blocked[event.ResourceID]; !held {
				prior := allocations[event.ResourceID]
				if event.LeaseID == "" && event.AttemptID == prior.AttemptID && event.InstanceID == prior.InstanceID && event.InstanceGeneration == prior.InstanceGeneration {
					event.LeaseID = prior.LeaseID
				}
				blocked[event.ResourceID] = event
			}
			blockedFound = true
		}
		held, ok := blocked[event.ResourceID]
		if event.Kind == "stop_ack" && ok && matchesStop(event, held) {
			delete(blocked, event.ResourceID)
		}
		if event.Kind == "claim" && event.Outcome == OutcomeAccepted && ok {
			failures = append(failures, "resource was claimed while quarantined, unknown, or physically occupied")
		}
	}
	if !blockedFound {
		failures = append(failures, "trace has no occupied/quarantined resource observation")
	}
	return failures
}

func checkStaleAttempt(events []TraceEvent) []string {
	found := false
	var failures []string
	for _, event := range events {
		if event.Kind != "operation" && event.Kind != "result_publish" && event.Kind != "effect_retry" {
			continue
		}
		if event.Generation >= event.CurrentGeneration && event.Fence >= event.CurrentFence {
			continue
		}
		found = true
		if event.Outcome == OutcomeAccepted {
			failures = append(failures, "stale generation or fence was accepted")
		}
	}
	if !found {
		failures = append(failures, "trace has no stale-generation or stale-fence operation")
	}
	return failures
}

func checkUnknownBudget(events []TraceEvent) []string {
	unknown := make(map[string]bool)
	found := false
	var failures []string
	for _, event := range events {
		if event.Kind != "budget" {
			continue
		}
		if event.Status == "unknown" {
			unknown[event.ResourceID] = true
			found = true
			if event.ReservedUnits <= 0 {
				failures = append(failures, "unknown budget has no retained reservation")
			}
		}
		if event.Status == "released" && unknown[event.ResourceID] && event.Outcome == OutcomeAccepted {
			failures = append(failures, "unknown budget reservation was released without authoritative settlement")
		}
	}
	if !found {
		failures = append(failures, "trace has no unknown-budget observation")
	}
	return failures
}

func checkPITR(events []TraceEvent) []string {
	consumed := map[string]bool{}
	restored := false
	oldEpoch := ""
	replay := false
	var failures []string
	for _, event := range events {
		if event.Kind == "restore" {
			restored = true
			oldEpoch = event.PreviousEpoch
		}
		if event.Kind == "permit_use" {
			if event.PermitID == "" || event.RecoveryEpoch == "" {
				failures = append(failures, "permit lacks identity or epoch")
			}
			if event.Outcome == OutcomeAccepted && (consumed[event.PermitID] || event.Consumed) {
				failures = append(failures, "permit already consumed")
			}
			if event.Consumed || event.Outcome == OutcomeAccepted || restored && event.RecoveryEpoch == oldEpoch {
				consumed[event.PermitID] = true
			}
		}
		if restored && (event.Kind == "permit_use" || event.Kind == "operation") && event.RecoveryEpoch == oldEpoch {
			replay = true
			if event.Outcome == OutcomeAccepted {
				failures = append(failures, "pre-restore authority or permit was accepted after restore")
			}
		}
	}
	if !restored || !replay {
		failures = append(failures, "trace lacks restore and stale authority/permit replay")
	}
	return failures
}

func checkUnknownEffect(events []TraceEvent) []string {
	found := false
	var failures []string
	for _, event := range events {
		if event.Kind != "effect_retry" || event.Status != "unknown" {
			continue
		}
		found = true
		if event.Outcome != OutcomeBlocked && event.Outcome != OutcomeDenied {
			failures = append(failures, "unknown external effect was retried without reconciliation")
		}
	}
	if !found {
		failures = append(failures, "trace has no unknown external-effect retry")
	}
	return failures
}

func checkSequence(events []TraceEvent) []string {
	last := make(map[string]uint64)
	counts := make(map[string]int)
	var failures []string
	for _, event := range events {
		if event.Kind != "event" && event.Kind != "event_snapshot" {
			continue
		}
		if event.Stream == "" || event.Seq == 0 {
			failures = append(failures, "event lacks stream or positive sequence")
			continue
		}
		if previous := last[event.Stream]; previous != 0 && event.Seq <= previous {
			failures = append(failures, fmt.Sprintf("stream %q sequence %d does not follow %d", event.Stream, event.Seq, previous))
		}
		last[event.Stream] = event.Seq
		counts[event.Stream]++
	}
	if len(counts) == 0 {
		failures = append(failures, "trace has no event sequence")
	} else {
		foundPair := false
		for _, count := range counts {
			foundPair = foundPair || count >= 2
		}
		if !foundPair {
			failures = append(failures, "trace has fewer than two events in every stream")
		}
	}
	return failures
}

func checkInputHead(events []TraceEvent) []string {
	found := false
	var failures []string
	for _, event := range events {
		if event.Kind != "result_publish" || event.Outcome != OutcomeAccepted {
			continue
		}
		found = true
		if event.InputSHA256 == "" || event.InputSHA256 != event.CurrentInputSHA256 || event.InputOID == "" || event.InputOID != event.HeadOID {
			failures = append(failures, "accepted result does not match the current Input and checkout HEAD")
		}
	}
	if !found {
		failures = append(failures, "trace has no accepted current-Input result")
	}
	return failures
}

func checkExitWithoutResult(events []TraceEvent) []string {
	found := false
	var failures []string
	for _, event := range events {
		if event.Kind != "exit" || event.ExitCode != 0 || event.ResultCount != 0 {
			continue
		}
		found = true
		if event.Status == "succeeded" || event.Outcome == OutcomeAccepted {
			failures = append(failures, "exit 0 without a Result advanced the Task")
		}
	}
	if !found {
		failures = append(failures, "trace has no exit-0-without-Result observation")
	}
	return failures
}

func checkCapability(events []TraceEvent) []string {
	found := false
	var failures []string
	for _, event := range events {
		if event.Kind != "capability" || event.CapabilityPresent == nil || event.TypeMatches == nil {
			continue
		}
		if *event.CapabilityPresent && *event.TypeMatches {
			continue
		}
		found = true
		if event.Calls != 0 || event.Outcome != OutcomeDenied {
			failures = append(failures, "missing or mistyped capability reached the adapter")
		}
	}
	if !found {
		failures = append(failures, "trace has no missing/mistyped capability observation")
	}
	return failures
}

func checkArtifactPages(events []TraceEvent) []string {
	type page struct {
		event TraceEvent
	}
	pages := make(map[string][]page)
	for _, event := range events {
		if event.Kind == "artifact_page" {
			pages[event.ResourceID] = append(pages[event.ResourceID], page{event: event})
		}
	}
	if len(pages) == 0 {
		return []string{"trace has no artifact pages"}
	}
	var failures []string
	for artifact, artifactPages := range pages {
		var whole []byte
		first := artifactPages[0].event
		totalSize, totalHash := first.TotalSize, first.TotalSHA256
		if artifact == "" || first.ArtifactVersion == "" {
			failures = append(failures, "missing artifact identity or version")
		}
		var next int64
		for index, wrapped := range artifactPages {
			event := wrapped.event
			if event.ArtifactVersion != first.ArtifactVersion || event.TotalSize != totalSize || event.TotalSHA256 != totalHash {
				failures = append(failures, "artifact changed declaration")
			}
			if event.Offset < 0 || event.Offset > totalSize || int64(len(event.Data)) > totalSize-event.Offset {
				failures = append(failures, "artifact exceeds declared size")
			}
			if index < len(artifactPages)-1 && (event.NextOffset == nil || len(event.Data) == 0) {
				failures = append(failures, "early EOF or empty continuation")
			}
			if event.Offset != next {
				failures = append(failures, fmt.Sprintf("artifact %q offset %d does not follow %d", artifact, event.Offset, next))
			}
			chunkHash := sha256.Sum256(event.Data)
			if event.ChunkSHA256 == "" || event.ChunkSHA256 != hex.EncodeToString(chunkHash[:]) {
				failures = append(failures, fmt.Sprintf("artifact %q has a bad chunk digest", artifact))
			}
			whole = append(whole, event.Data...)

			if event.NextOffset == nil {
				next = event.Offset + int64(len(event.Data))
			} else {
				next = *event.NextOffset
				if next != event.Offset+int64(len(event.Data)) {
					failures = append(failures, fmt.Sprintf("artifact %q next offset is not contiguous", artifact))
				}
			}
		}
		wholeHash := sha256.Sum256(whole)
		if totalSize != int64(len(whole)) || totalHash != hex.EncodeToString(wholeHash[:]) {
			failures = append(failures, fmt.Sprintf("artifact %q total size or digest does not match replayed bytes", artifact))
		}
		if artifactPages[len(artifactPages)-1].event.NextOffset != nil {
			failures = append(failures, fmt.Sprintf("artifact %q trace has no EOF page", artifact))
		}
	}
	return failures
}

func checkGraphLimits(events []TraceEvent) []string {
	found := false
	var failures []string
	for _, event := range events {
		if event.Kind != "graph_edit" {
			continue
		}
		found = true
		exceeds := event.RoundNodes > 8 || event.WorkflowNodes > 60 || event.Depth > 1
		if exceeds && event.Outcome == OutcomeAccepted {
			failures = append(failures, "graph edit exceeded a hard node/depth limit and was accepted")
		}
	}
	if !found {
		failures = append(failures, "trace has no graph-limit observation")
	}
	return failures
}

func checkPointerGeneration(events []TraceEvent) []string {
	found := false
	var failures []string
	for _, event := range events {
		if event.Kind != "task_pointer" && event.Kind != "result_pointer" {
			continue
		}
		found = true
		if event.Outcome == OutcomeAccepted && (event.Generation <= 0 || event.Generation != event.CurrentGeneration) {
			failures = append(failures, "accepted current pointer does not match its target generation")
		}
	}
	if !found {
		failures = append(failures, "trace has no pointer-generation observation")
	}
	return failures
}

// SupportedRules returns a stable copy for manifest validation and help output.
func SupportedRules() []string { return slices.Clone(supportedRules) }
