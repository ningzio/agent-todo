package model

import (
	"encoding/json"
	"errors"
	"fmt"
)

var ErrUnknownEnumValue = errors.New("unknown enum value")

// ParseEnum parses one exact string spelling from a closed enum set.
func ParseEnum[T ~string](value string, allowed []T) (T, error) {
	for _, candidate := range allowed {
		if value == string(candidate) {
			return candidate, nil
		}
	}
	var zero T
	return zero, fmt.Errorf("%w: %q", ErrUnknownEnumValue, value)
}

func marshalEnum[T ~string](value T, allowed []T) ([]byte, error) {
	if _, err := ParseEnum(string(value), allowed); err != nil {
		return nil, err
	}
	return json.Marshal(string(value))
}

func unmarshalEnum[T ~string](data []byte, allowed []T) (T, error) {
	var value string
	if err := json.Unmarshal(data, &value); err != nil {
		var zero T
		return zero, fmt.Errorf("enum value must be a JSON string: %w", err)
	}
	return ParseEnum(value, allowed)
}

// WorkflowStatus spells the workflow lifecycle from v4.1 §4 and P0-1 §2.4.
type WorkflowStatus string

const (
	WorkflowStatusOpen      WorkflowStatus = "open"
	WorkflowStatusRunning   WorkflowStatus = "running"
	WorkflowStatusSucceeded WorkflowStatus = "succeeded"
	WorkflowStatusFailed    WorkflowStatus = "failed"
	WorkflowStatusCancelled WorkflowStatus = "cancelled"
)

func AllWorkflowStatuses() []WorkflowStatus {
	return []WorkflowStatus{WorkflowStatusOpen, WorkflowStatusRunning, WorkflowStatusSucceeded, WorkflowStatusFailed, WorkflowStatusCancelled}
}

func ParseWorkflowStatus(value string) (WorkflowStatus, error) {
	return ParseEnum(value, AllWorkflowStatuses())
}

func (value WorkflowStatus) MarshalJSON() ([]byte, error) {
	return marshalEnum(value, AllWorkflowStatuses())
}

func (value *WorkflowStatus) UnmarshalJSON(data []byte) error {
	parsed, err := unmarshalEnum(data, AllWorkflowStatuses())
	if err == nil {
		*value = parsed
	}
	return err
}

// TaskStatus uses the v4.1 §3–4 and P0-1 §2.4 lifecycle with Result spellings for terminal states.
type TaskStatus string

const (
	TaskStatusWaiting         TaskStatus = "waiting"
	TaskStatusReady           TaskStatus = "ready"
	TaskStatusRunning         TaskStatus = "running"
	TaskStatusWaitingChildren TaskStatus = "waiting_children"
	TaskStatusSucceeded       TaskStatus = "succeeded"
	TaskStatusFailed          TaskStatus = "failed"
	TaskStatusCancelled       TaskStatus = "cancelled"
)

func AllTaskStatuses() []TaskStatus {
	return []TaskStatus{TaskStatusWaiting, TaskStatusReady, TaskStatusRunning, TaskStatusWaitingChildren, TaskStatusSucceeded, TaskStatusFailed, TaskStatusCancelled}
}

func ParseTaskStatus(value string) (TaskStatus, error) { return ParseEnum(value, AllTaskStatuses()) }

func (value TaskStatus) MarshalJSON() ([]byte, error) {
	return marshalEnum(value, AllTaskStatuses())
}

func (value *TaskStatus) UnmarshalJSON(data []byte) error {
	parsed, err := unmarshalEnum(data, AllTaskStatuses())
	if err == nil {
		*value = parsed
	}
	return err
}

// AttemptStatus distinguishes lease and execution outcomes per v4.1 §4 and P0-1 §2.4.
type AttemptStatus string

const (
	AttemptStatusLeased    AttemptStatus = "leased"
	AttemptStatusRunning   AttemptStatus = "running"
	AttemptStatusCompleted AttemptStatus = "completed"
	AttemptStatusFailed    AttemptStatus = "failed"
	AttemptStatusExpired   AttemptStatus = "expired"
	AttemptStatusRevoked   AttemptStatus = "revoked"
	AttemptStatusSuspended AttemptStatus = "suspended"
)

func AllAttemptStatuses() []AttemptStatus {
	return []AttemptStatus{AttemptStatusLeased, AttemptStatusRunning, AttemptStatusCompleted, AttemptStatusFailed, AttemptStatusExpired, AttemptStatusRevoked, AttemptStatusSuspended}
}

func ParseAttemptStatus(value string) (AttemptStatus, error) {
	return ParseEnum(value, AllAttemptStatuses())
}

func (value AttemptStatus) MarshalJSON() ([]byte, error) {
	return marshalEnum(value, AllAttemptStatuses())
}

func (value *AttemptStatus) UnmarshalJSON(data []byte) error {
	parsed, err := unmarshalEnum(data, AllAttemptStatuses())
	if err == nil {
		*value = parsed
	}
	return err
}

// ResultStatus is an immutable result outcome per v4.1 §3 and P0-1 §2.4.
type ResultStatus string

const (
	ResultStatusSucceeded ResultStatus = "succeeded"
	ResultStatusFailed    ResultStatus = "failed"
	ResultStatusCancelled ResultStatus = "cancelled"
)

func AllResultStatuses() []ResultStatus {
	return []ResultStatus{ResultStatusSucceeded, ResultStatusFailed, ResultStatusCancelled}
}

func ParseResultStatus(value string) (ResultStatus, error) {
	return ParseEnum(value, AllResultStatuses())
}

func (value ResultStatus) MarshalJSON() ([]byte, error) {
	return marshalEnum(value, AllResultStatuses())
}

func (value *ResultStatus) UnmarshalJSON(data []byte) error {
	parsed, err := unmarshalEnum(data, AllResultStatuses())
	if err == nil {
		*value = parsed
	}
	return err
}

// AssignmentStatus is the push dispatch lifecycle from v4.1 §5 and P0-1 §2.4.
type AssignmentStatus string

const (
	AssignmentStatusOffered    AssignmentStatus = "offered"
	AssignmentStatusClaimed    AssignmentStatus = "claimed"
	AssignmentStatusExpired    AssignmentStatus = "expired"
	AssignmentStatusRevoked    AssignmentStatus = "revoked"
	AssignmentStatusSuperseded AssignmentStatus = "superseded"
)

func AllAssignmentStatuses() []AssignmentStatus {
	return []AssignmentStatus{AssignmentStatusOffered, AssignmentStatusClaimed, AssignmentStatusExpired, AssignmentStatusRevoked, AssignmentStatusSuperseded}
}

func ParseAssignmentStatus(value string) (AssignmentStatus, error) {
	return ParseEnum(value, AllAssignmentStatuses())
}

func (value AssignmentStatus) MarshalJSON() ([]byte, error) {
	return marshalEnum(value, AllAssignmentStatuses())
}

func (value *AssignmentStatus) UnmarshalJSON(data []byte) error {
	parsed, err := unmarshalEnum(data, AllAssignmentStatuses())
	if err == nil {
		*value = parsed
	}
	return err
}

// SubscriptionStatus records active, expired and soft-unsubscribed bindings.
// P0-2b retains active and names both end states (v4.1 §5, P0-1 §2.4).
type SubscriptionStatus string

const (
	SubscriptionStatusActive       SubscriptionStatus = "active"
	SubscriptionStatusExpired      SubscriptionStatus = "expired"
	SubscriptionStatusUnsubscribed SubscriptionStatus = "unsubscribed"
)

func AllSubscriptionStatuses() []SubscriptionStatus {
	return []SubscriptionStatus{SubscriptionStatusActive, SubscriptionStatusExpired, SubscriptionStatusUnsubscribed}
}

func ParseSubscriptionStatus(value string) (SubscriptionStatus, error) {
	return ParseEnum(value, AllSubscriptionStatuses())
}

func (value SubscriptionStatus) MarshalJSON() ([]byte, error) {
	return marshalEnum(value, AllSubscriptionStatuses())
}

func (value *SubscriptionStatus) UnmarshalJSON(data []byte) error {
	parsed, err := unmarshalEnum(data, AllSubscriptionStatuses())
	if err == nil {
		*value = parsed
	}
	return err
}

// RoundStatus is the draft round spelling selected from v4.1 §4/§6 and P0-1 §2.4.
type RoundStatus string

const (
	RoundStatusOpen       RoundStatus = "open"
	RoundStatusActive     RoundStatus = "active"
	RoundStatusAccepted   RoundStatus = "accepted"
	RoundStatusSuperseded RoundStatus = "superseded"
)

func AllRoundStatuses() []RoundStatus {
	return []RoundStatus{RoundStatusOpen, RoundStatusActive, RoundStatusAccepted, RoundStatusSuperseded}
}

func ParseRoundStatus(value string) (RoundStatus, error) { return ParseEnum(value, AllRoundStatuses()) }

func (value RoundStatus) MarshalJSON() ([]byte, error) {
	return marshalEnum(value, AllRoundStatuses())
}

func (value *RoundStatus) UnmarshalJSON(data []byte) error {
	parsed, err := unmarshalEnum(data, AllRoundStatuses())
	if err == nil {
		*value = parsed
	}
	return err
}

// ResumeStatus retains ready and names the remaining yield states (v4.1 §4/§6, P0-1 §2.4).
type ResumeStatus string

const (
	ResumeStatusWaiting   ResumeStatus = "waiting"
	ResumeStatusReady     ResumeStatus = "ready"
	ResumeStatusConsumed  ResumeStatus = "consumed"
	ResumeStatusCancelled ResumeStatus = "cancelled"
)

func AllResumeStatuses() []ResumeStatus {
	return []ResumeStatus{ResumeStatusWaiting, ResumeStatusReady, ResumeStatusConsumed, ResumeStatusCancelled}
}

func ParseResumeStatus(value string) (ResumeStatus, error) {
	return ParseEnum(value, AllResumeStatuses())
}

func (value ResumeStatus) MarshalJSON() ([]byte, error) {
	return marshalEnum(value, AllResumeStatuses())
}

func (value *ResumeStatus) UnmarshalJSON(data []byte) error {
	parsed, err := unmarshalEnum(data, AllResumeStatuses())
	if err == nil {
		*value = parsed
	}
	return err
}

// AcceptanceStatus tracks whether a round's child acceptance is still current.
// The draft spellings are selected from v4.1 §4 and P0-1 §2.4.
type AcceptanceStatus string

const (
	AcceptanceStatusAccepted    AcceptanceStatus = "accepted"
	AcceptanceStatusInvalidated AcceptanceStatus = "invalidated"
)

func AllAcceptanceStatuses() []AcceptanceStatus {
	return []AcceptanceStatus{AcceptanceStatusAccepted, AcceptanceStatusInvalidated}
}

func ParseAcceptanceStatus(value string) (AcceptanceStatus, error) {
	return ParseEnum(value, AllAcceptanceStatuses())
}

func (value AcceptanceStatus) MarshalJSON() ([]byte, error) {
	return marshalEnum(value, AllAcceptanceStatuses())
}

func (value *AcceptanceStatus) UnmarshalJSON(data []byte) error {
	parsed, err := unmarshalEnum(data, AllAcceptanceStatuses())
	if err == nil {
		*value = parsed
	}
	return err
}

// IntegrationStatus preserves the candidate-generation states in v4.1 §4 and P0-1 §2.4.
type IntegrationStatus string

const (
	IntegrationStatusPlanning    IntegrationStatus = "planning"
	IntegrationStatusIntegrating IntegrationStatus = "integrating"
	IntegrationStatusTested      IntegrationStatus = "tested"
	IntegrationStatusPromoted    IntegrationStatus = "promoted"
	IntegrationStatusCommitted   IntegrationStatus = "committed"
	IntegrationStatusConflict    IntegrationStatus = "conflict"
	IntegrationStatusSuperseded  IntegrationStatus = "superseded"
	IntegrationStatusBlocked     IntegrationStatus = "blocked"
)

func AllIntegrationStatuses() []IntegrationStatus {
	return []IntegrationStatus{IntegrationStatusPlanning, IntegrationStatusIntegrating, IntegrationStatusTested, IntegrationStatusPromoted, IntegrationStatusCommitted, IntegrationStatusConflict, IntegrationStatusSuperseded, IntegrationStatusBlocked}
}

func ParseIntegrationStatus(value string) (IntegrationStatus, error) {
	return ParseEnum(value, AllIntegrationStatuses())
}

func (value IntegrationStatus) MarshalJSON() ([]byte, error) {
	return marshalEnum(value, AllIntegrationStatuses())
}

func (value *IntegrationStatus) UnmarshalJSON(data []byte) error {
	parsed, err := unmarshalEnum(data, AllIntegrationStatuses())
	if err == nil {
		*value = parsed
	}
	return err
}

// SlotStatus retains the physical slot states in v4.1 §6 and P0-1 §2.4.
type SlotStatus string

const (
	SlotStatusFree       SlotStatus = "free"
	SlotStatusOccupied   SlotStatus = "occupied"
	SlotStatusQuarantine SlotStatus = "quarantine"
	SlotStatusUnknown    SlotStatus = "unknown"
)

func AllSlotStatuses() []SlotStatus {
	return []SlotStatus{SlotStatusFree, SlotStatusOccupied, SlotStatusQuarantine, SlotStatusUnknown}
}

func ParseSlotStatus(value string) (SlotStatus, error) { return ParseEnum(value, AllSlotStatuses()) }

func (value SlotStatus) MarshalJSON() ([]byte, error) {
	return marshalEnum(value, AllSlotStatuses())
}

func (value *SlotStatus) UnmarshalJSON(data []byte) error {
	parsed, err := unmarshalEnum(data, AllSlotStatuses())
	if err == nil {
		*value = parsed
	}
	return err
}

// BudgetReservationStatus distinguishes reserved, unknown, settled and released amounts.
// P0-2b retains unknown and names the other states (v4.1 §6, P0-1 §2.4).
type BudgetReservationStatus string

const (
	BudgetReservationStatusReserved BudgetReservationStatus = "reserved"
	BudgetReservationStatusUnknown  BudgetReservationStatus = "unknown"
	BudgetReservationStatusSettled  BudgetReservationStatus = "settled"
	BudgetReservationStatusReleased BudgetReservationStatus = "released"
)

func AllBudgetReservationStatuses() []BudgetReservationStatus {
	return []BudgetReservationStatus{BudgetReservationStatusReserved, BudgetReservationStatusUnknown, BudgetReservationStatusSettled, BudgetReservationStatusReleased}
}

func ParseBudgetReservationStatus(value string) (BudgetReservationStatus, error) {
	return ParseEnum(value, AllBudgetReservationStatuses())
}

func (value BudgetReservationStatus) MarshalJSON() ([]byte, error) {
	return marshalEnum(value, AllBudgetReservationStatuses())
}

func (value *BudgetReservationStatus) UnmarshalJSON(data []byte) error {
	parsed, err := unmarshalEnum(data, AllBudgetReservationStatuses())
	if err == nil {
		*value = parsed
	}
	return err
}

// AgentInstanceStatus selects registration and isolation labels per v4.1 §5–6 and P0-1 §2.4.
type AgentInstanceStatus string

const (
	AgentInstanceStatusRegistered  AgentInstanceStatus = "registered"
	AgentInstanceStatusActive      AgentInstanceStatus = "active"
	AgentInstanceStatusQuarantined AgentInstanceStatus = "quarantined"
	AgentInstanceStatusRevoked     AgentInstanceStatus = "revoked"
)

func AllAgentInstanceStatuses() []AgentInstanceStatus {
	return []AgentInstanceStatus{AgentInstanceStatusRegistered, AgentInstanceStatusActive, AgentInstanceStatusQuarantined, AgentInstanceStatusRevoked}
}

func ParseAgentInstanceStatus(value string) (AgentInstanceStatus, error) {
	return ParseEnum(value, AllAgentInstanceStatuses())
}

func (value AgentInstanceStatus) MarshalJSON() ([]byte, error) {
	return marshalEnum(value, AllAgentInstanceStatuses())
}

func (value *AgentInstanceStatus) UnmarshalJSON(data []byte) error {
	parsed, err := unmarshalEnum(data, AllAgentInstanceStatuses())
	if err == nil {
		*value = parsed
	}
	return err
}

// GrantStatus covers one grant generation per v4.1 §5–6 and P0-1 §2.3–2.4.
type GrantStatus string

const (
	GrantStatusActive     GrantStatus = "active"
	GrantStatusRevoked    GrantStatus = "revoked"
	GrantStatusSuperseded GrantStatus = "superseded"
)

func AllGrantStatuses() []GrantStatus {
	return []GrantStatus{GrantStatusActive, GrantStatusRevoked, GrantStatusSuperseded}
}

func ParseGrantStatus(value string) (GrantStatus, error) { return ParseEnum(value, AllGrantStatuses()) }

func (value GrantStatus) MarshalJSON() ([]byte, error) {
	return marshalEnum(value, AllGrantStatuses())
}

func (value *GrantStatus) UnmarshalJSON(data []byte) error {
	parsed, err := unmarshalEnum(data, AllGrantStatuses())
	if err == nil {
		*value = parsed
	}
	return err
}

// CeilingStatus selects credential-ceiling labels per v4.1 §5–6 and P0-1 §2.3–2.4.
type CeilingStatus string

const (
	CeilingStatusActive     CeilingStatus = "active"
	CeilingStatusRevoked    CeilingStatus = "revoked"
	CeilingStatusSuperseded CeilingStatus = "superseded"
)

func AllCeilingStatuses() []CeilingStatus {
	return []CeilingStatus{CeilingStatusActive, CeilingStatusRevoked, CeilingStatusSuperseded}
}

func ParseCeilingStatus(value string) (CeilingStatus, error) {
	return ParseEnum(value, AllCeilingStatuses())
}

func (value CeilingStatus) MarshalJSON() ([]byte, error) {
	return marshalEnum(value, AllCeilingStatuses())
}

func (value *CeilingStatus) UnmarshalJSON(data []byte) error {
	parsed, err := unmarshalEnum(data, AllCeilingStatuses())
	if err == nil {
		*value = parsed
	}
	return err
}

// ArtifactStatus is the draft immutable-artifact publication and integrity lifecycle.
// The spellings follow v4.1 §3/§6 and P0-1 §2.4.
type ArtifactStatus string

const (
	ArtifactStatusPending     ArtifactStatus = "pending"
	ArtifactStatusVerified    ArtifactStatus = "verified"
	ArtifactStatusQuarantined ArtifactStatus = "quarantined"
	ArtifactStatusRetired     ArtifactStatus = "retired"
)

func AllArtifactStatuses() []ArtifactStatus {
	return []ArtifactStatus{ArtifactStatusPending, ArtifactStatusVerified, ArtifactStatusQuarantined, ArtifactStatusRetired}
}

func ParseArtifactStatus(value string) (ArtifactStatus, error) {
	return ParseEnum(value, AllArtifactStatuses())
}

func (value ArtifactStatus) MarshalJSON() ([]byte, error) {
	return marshalEnum(value, AllArtifactStatuses())
}

func (value *ArtifactStatus) UnmarshalJSON(data []byte) error {
	parsed, err := unmarshalEnum(data, AllArtifactStatuses())
	if err == nil {
		*value = parsed
	}
	return err
}

// BlobUploadStatus records the one-way upload lifecycle selected from v4.1 §3/§6
// and P0-1 §2.4.
type BlobUploadStatus string

const (
	BlobUploadStatusOpen      BlobUploadStatus = "open"
	BlobUploadStatusCompleted BlobUploadStatus = "completed"
	BlobUploadStatusAborted   BlobUploadStatus = "aborted"
	BlobUploadStatusExpired   BlobUploadStatus = "expired"
)

func AllBlobUploadStatuses() []BlobUploadStatus {
	return []BlobUploadStatus{BlobUploadStatusOpen, BlobUploadStatusCompleted, BlobUploadStatusAborted, BlobUploadStatusExpired}
}

func ParseBlobUploadStatus(value string) (BlobUploadStatus, error) {
	return ParseEnum(value, AllBlobUploadStatuses())
}

func (value BlobUploadStatus) MarshalJSON() ([]byte, error) {
	return marshalEnum(value, AllBlobUploadStatuses())
}

func (value *BlobUploadStatus) UnmarshalJSON(data []byte) error {
	parsed, err := unmarshalEnum(data, AllBlobUploadStatuses())
	if err == nil {
		*value = parsed
	}
	return err
}

// EffectStatus selects durable-intent labels per v4.1 §4/§6 and P0-1 §2.4.
type EffectStatus string

const (
	EffectStatusPrepared  EffectStatus = "prepared"
	EffectStatusInFlight  EffectStatus = "in_flight"
	EffectStatusConfirmed EffectStatus = "confirmed"
	EffectStatusUnknown   EffectStatus = "unknown"
	EffectStatusBlocked   EffectStatus = "blocked"
)

func AllEffectStatuses() []EffectStatus {
	return []EffectStatus{EffectStatusPrepared, EffectStatusInFlight, EffectStatusConfirmed, EffectStatusUnknown, EffectStatusBlocked}
}

func ParseEffectStatus(value string) (EffectStatus, error) {
	return ParseEnum(value, AllEffectStatuses())
}

func (value EffectStatus) MarshalJSON() ([]byte, error) {
	return marshalEnum(value, AllEffectStatuses())
}

func (value *EffectStatus) UnmarshalJSON(data []byte) error {
	parsed, err := unmarshalEnum(data, AllEffectStatuses())
	if err == nil {
		*value = parsed
	}
	return err
}

// ReconciliationStatus describes work progress; outcomes are a separate enum.
// The draft lifecycle follows v4.1 §6 and P0-1 §2.4.
type ReconciliationStatus string

const (
	ReconciliationStatusPending    ReconciliationStatus = "pending"
	ReconciliationStatusInProgress ReconciliationStatus = "in_progress"
	ReconciliationStatusResolved   ReconciliationStatus = "resolved"
	ReconciliationStatusBlocked    ReconciliationStatus = "blocked"
)

func AllReconciliationStatuses() []ReconciliationStatus {
	return []ReconciliationStatus{ReconciliationStatusPending, ReconciliationStatusInProgress, ReconciliationStatusResolved, ReconciliationStatusBlocked}
}

func ParseReconciliationStatus(value string) (ReconciliationStatus, error) {
	return ParseEnum(value, AllReconciliationStatuses())
}

func (value ReconciliationStatus) MarshalJSON() ([]byte, error) {
	return marshalEnum(value, AllReconciliationStatuses())
}

func (value *ReconciliationStatus) UnmarshalJSON(data []byte) error {
	parsed, err := unmarshalEnum(data, AllReconciliationStatuses())
	if err == nil {
		*value = parsed
	}
	return err
}

// CandidateReason records independent scheduling rejection causes per v4.1 §5
// and P0-1 §2.2/§2.4.
type CandidateReason string

const (
	CandidateReasonNoCandidate       CandidateReason = "no_candidate"
	CandidateReasonMissingValue      CandidateReason = "missing_value"
	CandidateReasonTypeMismatch      CandidateReason = "type_mismatch"
	CandidateReasonPredicateFailed   CandidateReason = "predicate_failed"
	CandidateReasonUnknownCapability CandidateReason = "unknown_capability"
	CandidateReasonPinMismatch       CandidateReason = "pin_mismatch"
	CandidateReasonOffline           CandidateReason = "offline"
	CandidateReasonSlotUnavailable   CandidateReason = "slot_unavailable"
	CandidateReasonBudgetUnavailable CandidateReason = "budget_unavailable"
)

func AllCandidateReasons() []CandidateReason {
	return []CandidateReason{CandidateReasonNoCandidate, CandidateReasonMissingValue, CandidateReasonTypeMismatch, CandidateReasonPredicateFailed, CandidateReasonUnknownCapability, CandidateReasonPinMismatch, CandidateReasonOffline, CandidateReasonSlotUnavailable, CandidateReasonBudgetUnavailable}
}

func ParseCandidateReason(value string) (CandidateReason, error) {
	return ParseEnum(value, AllCandidateReasons())
}

func (value CandidateReason) MarshalJSON() ([]byte, error) {
	return marshalEnum(value, AllCandidateReasons())
}

func (value *CandidateReason) UnmarshalJSON(data []byte) error {
	parsed, err := unmarshalEnum(data, AllCandidateReasons())
	if err == nil {
		*value = parsed
	}
	return err
}

// TaskBlockReason labels waiting causes per v4.1 §3/§4/§6 and P0-1 §2.4.
type TaskBlockReason string

const (
	TaskBlockReasonDependencyFailed  TaskBlockReason = "dependency_failed"
	TaskBlockReasonDependencyWaiting TaskBlockReason = "dependency_waiting"
	TaskBlockReasonResourceUnknown   TaskBlockReason = "resource_unknown"
	TaskBlockReasonEffectUnknown     TaskBlockReason = "effect_unknown"
)

func AllTaskBlockReasons() []TaskBlockReason {
	return []TaskBlockReason{TaskBlockReasonDependencyFailed, TaskBlockReasonDependencyWaiting, TaskBlockReasonResourceUnknown, TaskBlockReasonEffectUnknown}
}

func ParseTaskBlockReason(value string) (TaskBlockReason, error) {
	return ParseEnum(value, AllTaskBlockReasons())
}

func (value TaskBlockReason) MarshalJSON() ([]byte, error) {
	return marshalEnum(value, AllTaskBlockReasons())
}

func (value *TaskBlockReason) UnmarshalJSON(data []byte) error {
	parsed, err := unmarshalEnum(data, AllTaskBlockReasons())
	if err == nil {
		*value = parsed
	}
	return err
}

// IntegrationReason retains drift and names other causes per v4.1 §4/§6 and P0-1 §2.2/§2.4.
type IntegrationReason string

const (
	IntegrationReasonDrift                 IntegrationReason = "drift"
	IntegrationReasonDependencyInvalidated IntegrationReason = "dependency_invalidated"
	IntegrationReasonRejectedResult        IntegrationReason = "rejected_result"
	IntegrationReasonUnknownInFlight       IntegrationReason = "unknown_in_flight"
	IntegrationReasonAuthorizationChanged  IntegrationReason = "authorization_changed"
	IntegrationReasonResourceQuarantined   IntegrationReason = "resource_quarantined"
)

func AllIntegrationReasons() []IntegrationReason {
	return []IntegrationReason{IntegrationReasonDrift, IntegrationReasonDependencyInvalidated, IntegrationReasonRejectedResult, IntegrationReasonUnknownInFlight, IntegrationReasonAuthorizationChanged, IntegrationReasonResourceQuarantined}
}

func ParseIntegrationReason(value string) (IntegrationReason, error) {
	return ParseEnum(value, AllIntegrationReasons())
}

func (value IntegrationReason) MarshalJSON() ([]byte, error) {
	return marshalEnum(value, AllIntegrationReasons())
}

func (value *IntegrationReason) UnmarshalJSON(data []byte) error {
	parsed, err := unmarshalEnum(data, AllIntegrationReasons())
	if err == nil {
		*value = parsed
	}
	return err
}

// ReconciliationClass classifies outcomes per v4.1 §4/§6 and P0-1 §2.2/§2.4, retaining drift.
type ReconciliationClass string

const (
	ReconciliationClassApplied    ReconciliationClass = "applied"
	ReconciliationClassNotApplied ReconciliationClass = "not_applied"
	ReconciliationClassUnknown    ReconciliationClass = "unknown"
	ReconciliationClassDrift      ReconciliationClass = "drift"
)

func AllReconciliationClasses() []ReconciliationClass {
	return []ReconciliationClass{ReconciliationClassApplied, ReconciliationClassNotApplied, ReconciliationClassUnknown, ReconciliationClassDrift}
}

func ParseReconciliationClass(value string) (ReconciliationClass, error) {
	return ParseEnum(value, AllReconciliationClasses())
}

func (value ReconciliationClass) MarshalJSON() ([]byte, error) {
	return marshalEnum(value, AllReconciliationClasses())
}

func (value *ReconciliationClass) UnmarshalJSON(data []byte) error {
	parsed, err := unmarshalEnum(data, AllReconciliationClasses())
	if err == nil {
		*value = parsed
	}
	return err
}
