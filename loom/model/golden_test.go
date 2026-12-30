package model

import (
	"bytes"
	"encoding/json"
	"errors"
	"os"
	"slices"
	"testing"
)

type contractGolden struct {
	ID                    ID                        `json:"id"`
	Generation            Generation                `json:"generation"`
	Revision              Revision                  `json:"revision"`
	Version               Version                   `json:"version"`
	Fence                 Fence                     `json:"fence"`
	Counter               Counter                   `json:"counter"`
	Cursor                Cursor                    `json:"cursor"`
	RecoveryEpoch         RecoveryEpoch             `json:"recovery_epoch"`
	FenceRef              FenceRef                  `json:"fence_ref"`
	Error                 AppError                  `json:"error"`
	WorkflowStatuses      []WorkflowStatus          `json:"workflow_statuses"`
	TaskStatuses          []TaskStatus              `json:"task_statuses"`
	AttemptStatuses       []AttemptStatus           `json:"attempt_statuses"`
	ResultStatuses        []ResultStatus            `json:"result_statuses"`
	AssignmentStatuses    []AssignmentStatus        `json:"assignment_statuses"`
	SubscriptionStatuses  []SubscriptionStatus      `json:"subscription_statuses"`
	RoundStatuses         []RoundStatus             `json:"round_statuses"`
	ResumeStatuses        []ResumeStatus            `json:"resume_statuses"`
	AcceptanceStatuses    []AcceptanceStatus        `json:"acceptance_statuses"`
	IntegrationStatuses   []IntegrationStatus       `json:"integration_statuses"`
	SlotStatuses          []SlotStatus              `json:"slot_statuses"`
	BudgetStatuses        []BudgetReservationStatus `json:"budget_reservation_statuses"`
	AgentInstanceStatuses []AgentInstanceStatus     `json:"agent_instance_statuses"`
	GrantStatuses         []GrantStatus             `json:"grant_statuses"`
	CeilingStatuses       []CeilingStatus           `json:"ceiling_statuses"`
	ArtifactStatuses      []ArtifactStatus          `json:"artifact_statuses"`
	BlobUploadStatuses    []BlobUploadStatus        `json:"blob_upload_statuses"`
	EffectStatuses        []EffectStatus            `json:"effect_statuses"`
	ReconciliationStates  []ReconciliationStatus    `json:"reconciliation_statuses"`
	CandidateReasons      []CandidateReason         `json:"candidate_reasons"`
	TaskBlockReasons      []TaskBlockReason         `json:"task_block_reasons"`
	IntegrationReasons    []IntegrationReason       `json:"integration_reasons"`
	ReconciliationClasses []ReconciliationClass     `json:"reconciliation_classes"`
}

func TestContractWireGolden(t *testing.T) {
	appError, err := NewAppError(ErrorUnavailable, "trace-abc", map[string]any{
		"retry_after_seconds": 3,
		"private_stack":       "must not leave the process",
	})
	if err != nil {
		t.Fatal(err)
	}
	workflowID := ID("550e8400-e29b-41d4-a716-446655440000")
	taskID := ID("550e8400-e29b-41d4-a716-446655440001")
	attemptID := ID("550e8400-e29b-41d4-a716-446655440002")
	value := contractGolden{
		ID:                    workflowID,
		Generation:            2,
		Revision:              17,
		Version:               Version(9223372036854775807),
		Fence:                 9223372036854775806,
		Counter:               99,
		Cursor:                "epoch-1/owner-stream/99",
		RecoveryEpoch:         "epoch-2026-12-30-a",
		FenceRef:              FenceRef{WorkflowID: workflowID, TaskID: taskID, Generation: 2, AttemptID: attemptID, Fence: 12, RecoveryEpoch: "epoch-2026-12-30-a"},
		Error:                 appError,
		WorkflowStatuses:      AllWorkflowStatuses(),
		TaskStatuses:          AllTaskStatuses(),
		AttemptStatuses:       AllAttemptStatuses(),
		ResultStatuses:        AllResultStatuses(),
		AssignmentStatuses:    AllAssignmentStatuses(),
		SubscriptionStatuses:  AllSubscriptionStatuses(),
		RoundStatuses:         AllRoundStatuses(),
		ResumeStatuses:        AllResumeStatuses(),
		AcceptanceStatuses:    AllAcceptanceStatuses(),
		IntegrationStatuses:   AllIntegrationStatuses(),
		SlotStatuses:          AllSlotStatuses(),
		BudgetStatuses:        AllBudgetReservationStatuses(),
		AgentInstanceStatuses: AllAgentInstanceStatuses(),
		GrantStatuses:         AllGrantStatuses(),
		CeilingStatuses:       AllCeilingStatuses(),
		ArtifactStatuses:      AllArtifactStatuses(),
		BlobUploadStatuses:    AllBlobUploadStatuses(),
		EffectStatuses:        AllEffectStatuses(),
		ReconciliationStates:  AllReconciliationStatuses(),
		CandidateReasons:      AllCandidateReasons(),
		TaskBlockReasons:      AllTaskBlockReasons(),
		IntegrationReasons:    AllIntegrationReasons(),
		ReconciliationClasses: AllReconciliationClasses(),
	}

	got, err := json.MarshalIndent(value, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	got = append(got, '\n')
	want, err := os.ReadFile("testdata/contracts.golden.json")
	if err != nil {
		t.Fatal(err)
	}
	var canonicalGot bytes.Buffer
	if err := json.Compact(&canonicalGot, got); err != nil {
		t.Fatal(err)
	}
	var canonicalWant bytes.Buffer
	if err := json.Compact(&canonicalWant, want); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(canonicalGot.Bytes(), canonicalWant.Bytes()) {
		t.Fatalf("contract wire differs from golden\n--- got ---\n%s\n--- want ---\n%s", got, want)
	}

	var decoded contractGolden
	if err := json.Unmarshal(want, &decoded); err != nil {
		t.Fatalf("decode golden: %v", err)
	}
	decodedJSON, err := json.MarshalIndent(decoded, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	var canonicalDecoded bytes.Buffer
	if err := json.Compact(&canonicalDecoded, decodedJSON); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(canonicalDecoded.Bytes(), canonicalWant.Bytes()) {
		t.Fatalf("golden round-trip differs\n got: %s\nwant: %s", canonicalDecoded.Bytes(), canonicalWant.Bytes())
	}
}

func TestIDUUIDv4ValidationAndGeneration(t *testing.T) {
	want := "550e8400-e29b-41d4-a716-446655440000"
	parsed, err := ParseID(want)
	if err != nil || string(parsed) != want {
		t.Fatalf("ParseID(%q) = %q, %v", want, parsed, err)
	}
	for _, invalid := range []string{
		"550E8400-E29B-41D4-A716-446655440000",
		"550e8400-e29b-11d4-a716-446655440000",
		"550e8400-e29b-41d4-7716-446655440000",
		"550e8400e29b41d4a716446655440000",
	} {
		if _, err := ParseID(invalid); !errors.Is(err, ErrInvalidID) {
			t.Errorf("ParseID(%q) error = %v, want ErrInvalidID", invalid, err)
		}
	}
	generated, err := NewID()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := ParseID(string(generated)); err != nil {
		t.Fatalf("NewID generated invalid value %q: %v", generated, err)
	}
	if _, err := json.Marshal(ID("not-an-id")); !errors.Is(err, ErrInvalidID) {
		t.Fatalf("invalid ID marshal error = %v", err)
	}
}

func TestBigintWireParsingAndJSON(t *testing.T) {
	valid := map[string]int64{"0": 0, "1": 1, "9223372036854775807": 9223372036854775807}
	for raw, expected := range valid {
		parsed, err := ParseFence(raw)
		if err != nil || int64(parsed) != expected {
			t.Errorf("ParseFence(%q) = %d, %v", raw, parsed, err)
		}
		encoded, err := json.Marshal(parsed)
		if err != nil || string(encoded) != `"`+raw+`"` {
			t.Errorf("json.Marshal(Fence(%q)) = %s, %v", raw, encoded, err)
		}
	}
	for _, raw := range []string{"", "-1", "+1", "01", "-0", "9223372036854775808"} {
		if _, err := ParseRevision(raw); !errors.Is(err, ErrInvalidWireInteger) {
			t.Errorf("ParseRevision(%q) error = %v, want ErrInvalidWireInteger", raw, err)
		}
	}
	for _, raw := range []string{`1`, `-1`, `"01"`, `"-1"`, `"9223372036854775808"`} {
		var fence Fence
		if err := json.Unmarshal([]byte(raw), &fence); !errors.Is(err, ErrInvalidWireInteger) {
			t.Errorf("Unmarshal Fence %s error = %v, want ErrInvalidWireInteger", raw, err)
		}
	}
	for name, encoded := range map[string]any{"revision": Revision(-1), "version": Version(-1), "fence": Fence(-1), "generation": Generation(-1), "counter": Counter(-1)} {
		if _, err := json.Marshal(encoded); !errors.Is(err, ErrInvalidWireInteger) {
			t.Errorf("marshal negative %s error = %v, want ErrInvalidWireInteger", name, err)
		}
	}
}

func TestErrorRegistryCompletenessAndHiddenNotFound(t *testing.T) {
	if err := ValidateErrorRegistry(); err != nil {
		t.Fatal(err)
	}
	known := []ErrorCode{
		ErrorInvalidArgument, ErrorUnauthenticated, ErrorPermissionDenied, ErrorNotFound,
		ErrorConflict, ErrorStaleLease, ErrorStaleInput, ErrorIdempotencyConflict,
		ErrorStaleDispatch, ErrorAlreadyClaimed, ErrorAuthorizationChanged, ErrorQuotaExceeded,
		ErrorUnavailable, ErrorArtifactIntegrity, ErrorCursorResetRequired, ErrorBlocked,
	}
	definitions := ErrorDefinitions()
	if len(definitions) != len(known) {
		t.Fatalf("registry has %d definitions, want %d", len(definitions), len(known))
	}
	expectedStatus := map[ErrorCode]int{
		ErrorInvalidArgument: 400, ErrorUnauthenticated: 401, ErrorPermissionDenied: 403, ErrorNotFound: 404,
		ErrorConflict: 409, ErrorStaleLease: 409, ErrorStaleInput: 409, ErrorIdempotencyConflict: 409,
		ErrorStaleDispatch: 409, ErrorAlreadyClaimed: 409, ErrorAuthorizationChanged: 403,
		ErrorQuotaExceeded: 429, ErrorUnavailable: 503, ErrorArtifactIntegrity: 409,
		ErrorCursorResetRequired: 409, ErrorBlocked: 409,
	}
	seen := make(map[ErrorCode]bool, len(definitions))
	for _, definition := range definitions {
		if seen[definition.Code] {
			t.Errorf("duplicate code %q", definition.Code)
		}
		seen[definition.Code] = true
		if definition.HTTPStatus != expectedStatus[definition.Code] {
			t.Errorf("code %q HTTP status = %d, want %d", definition.Code, definition.HTTPStatus, expectedStatus[definition.Code])
		}
		expectedRetryable := definition.Code == ErrorUnavailable
		if definition.Retryable != expectedRetryable {
			t.Errorf("code %q retryable = %t, want %t", definition.Code, definition.Retryable, expectedRetryable)
		}
	}
	for _, code := range known {
		if !seen[code] {
			t.Errorf("registered code missing: %q", code)
		}
	}
	if _, err := NewAppError(ErrorCode("unknown_code"), "trace-1", nil); !errors.Is(err, ErrUnknownErrorCode) {
		t.Fatalf("unknown error code error = %v", err)
	}
	appError, err := NewAppError(ErrorNotFound, "trace-1", map[string]any{
		"task_id": "private-task",
		"owner":   "private-owner",
	})
	if err != nil {
		t.Fatal(err)
	}
	encoded, err := json.Marshal(appError)
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Contains(encoded, []byte("private-task")) || bytes.Contains(encoded, []byte("private-owner")) || bytes.Contains(encoded, []byte("details")) {
		t.Fatalf("not_found exposed hidden scope: %s", encoded)
	}
	if string(appError.Code) != "not_found" || appError.Message != "resource not found" || appError.Details != nil {
		t.Fatalf("not_found was not canonicalized: %#v", appError)
	}
	unsafeDetail, err := NewAppError(ErrorUnavailable, "trace-2", map[string]any{
		"retry_after_seconds": map[string]any{"private": "nested data"},
	})
	if err != nil {
		t.Fatal(err)
	}
	if unsafeDetail.Details != nil {
		t.Fatalf("non-scalar public detail was retained: %#v", unsafeDetail.Details)
	}
}

func checkEnumWire[T ~string](t *testing.T, values []T) {
	t.Helper()
	for _, value := range values {
		data, err := json.Marshal(value)
		if err != nil || string(data) != `"`+string(value)+`"` {
			t.Fatalf("marshal %q: %s, %v", value, data, err)
		}
		var decoded T
		if err := json.Unmarshal(data, &decoded); err != nil || decoded != value {
			t.Fatalf("round trip %q: %q, %v", value, decoded, err)
		}
	}
	// A spelling registered on another enum must not expand this type's set.
	foreign := T(IntegrationReasonDrift)
	if slices.Contains(values, foreign) {
		foreign = T(TaskStatusRunning)
	}
	for _, bad := range []T{"", "unknown_value", foreign} {
		if _, err := json.Marshal(bad); !errors.Is(err, ErrUnknownEnumValue) {
			t.Errorf("marshal %q: got %v, want ErrUnknownEnumValue", bad, err)
		}
		var decoded T
		if err := json.Unmarshal([]byte(`"`+string(bad)+`"`), &decoded); !errors.Is(err, ErrUnknownEnumValue) {
			t.Errorf("unmarshal %q: got %v, want ErrUnknownEnumValue", bad, err)
		}
	}
}

func TestEveryEnumWireClosedSet(t *testing.T) {
	t.Run("WorkflowStatus", func(t *testing.T) { checkEnumWire(t, AllWorkflowStatuses()) })
	t.Run("TaskStatus", func(t *testing.T) { checkEnumWire(t, AllTaskStatuses()) })
	t.Run("AttemptStatus", func(t *testing.T) { checkEnumWire(t, AllAttemptStatuses()) })
	t.Run("ResultStatus", func(t *testing.T) { checkEnumWire(t, AllResultStatuses()) })
	t.Run("AssignmentStatus", func(t *testing.T) { checkEnumWire(t, AllAssignmentStatuses()) })
	t.Run("SubscriptionStatus", func(t *testing.T) { checkEnumWire(t, AllSubscriptionStatuses()) })
	t.Run("RoundStatus", func(t *testing.T) { checkEnumWire(t, AllRoundStatuses()) })
	t.Run("ResumeStatus", func(t *testing.T) { checkEnumWire(t, AllResumeStatuses()) })
	t.Run("AcceptanceStatus", func(t *testing.T) { checkEnumWire(t, AllAcceptanceStatuses()) })
	t.Run("IntegrationStatus", func(t *testing.T) { checkEnumWire(t, AllIntegrationStatuses()) })
	t.Run("SlotStatus", func(t *testing.T) { checkEnumWire(t, AllSlotStatuses()) })
	t.Run("BudgetReservationStatus", func(t *testing.T) { checkEnumWire(t, AllBudgetReservationStatuses()) })
	t.Run("AgentInstanceStatus", func(t *testing.T) { checkEnumWire(t, AllAgentInstanceStatuses()) })
	t.Run("GrantStatus", func(t *testing.T) { checkEnumWire(t, AllGrantStatuses()) })
	t.Run("CeilingStatus", func(t *testing.T) { checkEnumWire(t, AllCeilingStatuses()) })
	t.Run("ArtifactStatus", func(t *testing.T) { checkEnumWire(t, AllArtifactStatuses()) })
	t.Run("BlobUploadStatus", func(t *testing.T) { checkEnumWire(t, AllBlobUploadStatuses()) })
	t.Run("EffectStatus", func(t *testing.T) { checkEnumWire(t, AllEffectStatuses()) })
	t.Run("ReconciliationStatus", func(t *testing.T) { checkEnumWire(t, AllReconciliationStatuses()) })
	t.Run("CandidateReason", func(t *testing.T) { checkEnumWire(t, AllCandidateReasons()) })
	t.Run("TaskBlockReason", func(t *testing.T) { checkEnumWire(t, AllTaskBlockReasons()) })
	t.Run("IntegrationReason", func(t *testing.T) { checkEnumWire(t, AllIntegrationReasons()) })
	t.Run("ReconciliationClass", func(t *testing.T) { checkEnumWire(t, AllReconciliationClasses()) })
}

func TestArtifactIntegrityHTTPAndPublicEnvelope(t *testing.T) {
	const want = `{"code":"artifact_integrity_error","message":"artifact integrity check failed","retryable":false,"trace_id":"trace-1"}`
	for _, tc := range []struct {
		name    string
		failure ArtifactIntegrityFailure
		status  int
	}{
		{"upload digest mismatch", UploadDigestMismatch, 400},
		{"upload total length mismatch", UploadLengthMismatch, 400},
		{"stored copy corrupt", StoredCopyCorrupt, 409},
	} {
		t.Run(tc.name, func(t *testing.T) {
			def, ok := ArtifactIntegrityDefinition(tc.failure)
			if !ok || def.Code != ErrorArtifactIntegrity || def.HTTPStatus != tc.status || def.Retryable {
				t.Fatalf("got %+v, want non-retryable integrity error with status %d", def, tc.status)
			}
			app, err := NewAppError(def.Code, "trace-1", map[string]any{"digest": "private", "size": 8})
			if err != nil {
				t.Fatal(err)
			}
			data, err := json.Marshal(app)
			if err != nil || string(data) != want {
				t.Fatalf("envelope = %s, %v", data, err)
			}
			var decoded AppError
			if err := json.Unmarshal(data, &decoded); err != nil || decoded.Code != def.Code || decoded.Retryable || decoded.Details != nil {
				t.Fatalf("decode = %+v, %v", decoded, err)
			}
		})
	}
	if _, ok := ArtifactIntegrityDefinition(0); ok {
		t.Fatal("unknown integrity finding accepted")
	}
	if def, ok := LookupErrorDefinition(ErrorInvalidArgument); !ok || def.HTTPStatus != 400 || def.Retryable {
		t.Fatalf("invalid parameter format mapping changed: %+v", def)
	}
}

func TestRequiredErrorFieldsAndSafeString(t *testing.T) {
	fields := map[string]any{"code": "not_found", "message": "resource not found", "retryable": false, "trace_id": "trace-1"}
	var app AppError
	check := func(want error) {
		t.Helper()
		data, err := json.Marshal(fields)
		if err != nil {
			t.Fatal(err)
		}
		if err := json.Unmarshal(data, &app); !errors.Is(err, want) {
			t.Fatalf("unmarshal %s: got %v, want %v", data, err, want)
		}
	}
	check(nil)
	if app.Retryable || app.Code != ErrorNotFound || app.TraceID != "trace-1" {
		t.Fatalf("incorrectly decoded valid false: %+v", app)
	}
	for _, key := range []string{"code", "message", "retryable", "trace_id"} {
		saved := fields[key]
		delete(fields, key)
		check(ErrInvalidErrorEnvelope)
		fields[key] = nil
		check(ErrInvalidErrorEnvelope)
		fields[key] = saved
	}
	fields["retryable"] = true
	check(ErrInvalidErrorEnvelope)
	fields["code"] = "unregistered"
	check(ErrUnknownErrorCode)
	app.Message = "example-private"
	if got := app.Error(); got != "not_found: resource not found" {
		t.Fatalf("unsafe error text: %q", got)
	}
	app.Code = "example-private"
	if got := app.Error(); got != ErrUnknownErrorCode.Error() {
		t.Fatalf("unsafe unknown error text: %q", got)
	}
}
