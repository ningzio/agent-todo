package graph

import (
	"strings"

	"github.com/ningzio/agent-todo/loom/model"
)

// The matrices encode the lifecycle draft in v4.1 §4 and P0-1 §2.4.
// Terminal Task results, cancelled-workflow effects and old-round immutability remain distinct.
var (
	workflowMatrix = mustMatrix(model.AllWorkflowStatuses(), map[model.WorkflowStatus][]model.WorkflowStatus{
		model.WorkflowStatusOpen:    {model.WorkflowStatusRunning},
		model.WorkflowStatusRunning: {model.WorkflowStatusSucceeded, model.WorkflowStatusFailed, model.WorkflowStatusCancelled},
	})
	taskMatrix = mustMatrix(model.AllTaskStatuses(), map[model.TaskStatus][]model.TaskStatus{
		model.TaskStatusWaiting:         {model.TaskStatusReady, model.TaskStatusCancelled},
		model.TaskStatusReady:           {model.TaskStatusWaiting, model.TaskStatusRunning, model.TaskStatusCancelled},
		model.TaskStatusRunning:         {model.TaskStatusReady, model.TaskStatusWaitingChildren, model.TaskStatusSucceeded, model.TaskStatusFailed, model.TaskStatusCancelled},
		model.TaskStatusWaitingChildren: {model.TaskStatusReady, model.TaskStatusCancelled},
	})
	attemptMatrix = mustMatrix(model.AllAttemptStatuses(), map[model.AttemptStatus][]model.AttemptStatus{
		model.AttemptStatusLeased:  {model.AttemptStatusRunning, model.AttemptStatusExpired, model.AttemptStatusRevoked},
		model.AttemptStatusRunning: {model.AttemptStatusCompleted, model.AttemptStatusFailed, model.AttemptStatusExpired, model.AttemptStatusRevoked, model.AttemptStatusSuspended},
	})
	roundMatrix = mustMatrix(model.AllRoundStatuses(), map[model.RoundStatus][]model.RoundStatus{
		model.RoundStatusOpen:     {model.RoundStatusActive, model.RoundStatusSuperseded},
		model.RoundStatusActive:   {model.RoundStatusAccepted, model.RoundStatusSuperseded},
		model.RoundStatusAccepted: {model.RoundStatusSuperseded},
	})
	resumeMatrix = mustMatrix(model.AllResumeStatuses(), map[model.ResumeStatus][]model.ResumeStatus{
		model.ResumeStatusWaiting: {model.ResumeStatusReady, model.ResumeStatusCancelled},
		model.ResumeStatusReady:   {model.ResumeStatusConsumed, model.ResumeStatusCancelled},
	})
	acceptanceMatrix = mustMatrix(model.AllAcceptanceStatuses(), map[model.AcceptanceStatus][]model.AcceptanceStatus{
		model.AcceptanceStatusAccepted: {model.AcceptanceStatusInvalidated},
	})
	integrationMatrix = mustMatrix(model.AllIntegrationStatuses(), map[model.IntegrationStatus][]model.IntegrationStatus{
		model.IntegrationStatusPlanning:    {model.IntegrationStatusIntegrating, model.IntegrationStatusConflict, model.IntegrationStatusSuperseded, model.IntegrationStatusBlocked},
		model.IntegrationStatusIntegrating: {model.IntegrationStatusTested, model.IntegrationStatusConflict, model.IntegrationStatusSuperseded, model.IntegrationStatusBlocked},
		model.IntegrationStatusTested:      {model.IntegrationStatusPromoted, model.IntegrationStatusConflict, model.IntegrationStatusSuperseded, model.IntegrationStatusBlocked},
		model.IntegrationStatusPromoted:    {model.IntegrationStatusCommitted, model.IntegrationStatusConflict, model.IntegrationStatusSuperseded, model.IntegrationStatusBlocked},
		model.IntegrationStatusConflict:    {model.IntegrationStatusSuperseded, model.IntegrationStatusBlocked},
	})
)

func mustMatrix[T ~string](states []T, edges map[T][]T) *model.TransitionMatrix[T] {
	matrix, err := model.NewTransitionMatrix(states, edges)
	if err != nil {
		panic(err)
	}
	return matrix
}

// WorkflowTransitionMatrix returns the immutable workflow transition lookup.
func WorkflowTransitionMatrix() *model.TransitionMatrix[model.WorkflowStatus] {
	return workflowMatrix.View()
}

// TaskTransitionMatrix returns the immutable task transition lookup.
func TaskTransitionMatrix() *model.TransitionMatrix[model.TaskStatus] { return taskMatrix.View() }

// AttemptTransitionMatrix returns the immutable attempt/lease transition lookup.
func AttemptTransitionMatrix() *model.TransitionMatrix[model.AttemptStatus] {
	return attemptMatrix.View()
}

// RoundTransitionMatrix returns the draft round transition lookup.
func RoundTransitionMatrix() *model.TransitionMatrix[model.RoundStatus] { return roundMatrix.View() }

// ResumeTransitionMatrix returns the draft resume/yield transition lookup.
func ResumeTransitionMatrix() *model.TransitionMatrix[model.ResumeStatus] { return resumeMatrix.View() }

// AcceptanceTransitionMatrix returns the current-round acceptance lookup.
func AcceptanceTransitionMatrix() *model.TransitionMatrix[model.AcceptanceStatus] {
	return acceptanceMatrix.View()
}

// IntegrationTransitionMatrix returns the candidate-generation transition lookup.
func IntegrationTransitionMatrix() *model.TransitionMatrix[model.IntegrationStatus] {
	return integrationMatrix.View()
}

// CheckWorkflowTransition validates a workflow state change.
func CheckWorkflowTransition(from, to model.WorkflowStatus) error {
	return workflowMatrix.Check(from, to)
}

// CheckTaskTransition checks same-generation edges only. For ready -> waiting
// also check the Input binding with InvalidateDependency. Rework uses ReopenTask.
func CheckTaskTransition(from, to model.TaskStatus) error { return taskMatrix.Check(from, to) }

// CheckAttemptTransition validates an attempt state change.
func CheckAttemptTransition(from, to model.AttemptStatus) error { return attemptMatrix.Check(from, to) }

// CheckRoundTransition validates a round state change.
func CheckRoundTransition(from, to model.RoundStatus) error { return roundMatrix.Check(from, to) }

// CheckResumeTransition validates a yield/resume state change.
func CheckResumeTransition(from, to model.ResumeStatus) error { return resumeMatrix.Check(from, to) }

// CheckAcceptanceTransition invalidates old acceptance without changing its history.
func CheckAcceptanceTransition(from, to model.AcceptanceStatus) error {
	return acceptanceMatrix.Check(from, to)
}

// CheckIntegrationTransition validates a candidate-generation state change.
func CheckIntegrationTransition(from, to model.IntegrationStatus) error {
	return integrationMatrix.Check(from, to)
}

// ResultRef identifies an immutable published version (v4.1 §3, P0-1 §2.1).
type ResultRef struct {
	ID      model.ID
	Version model.Version
}

func (r ResultRef) valid() bool {
	_, err := model.ParseID(string(r.ID))
	return err == nil && r.Version >= 0
}

// TaskGeneration is the locked Task projection used by the transition rules.
// InputSealed stays true on retry, including when the status returns to ready.
type TaskGeneration struct {
	TaskID        model.ID
	Generation    model.Generation
	Status        model.TaskStatus
	InputSealed   bool
	CurrentResult *ResultRef
}

// InvalidateDependency computes the same-transaction update of one ready
// successor and its affected edge on upstream reopen (v4.1 §3/§6, P0-1 §2.4).
// A replacement must be a currently accepted Result. Persist the returned
// state and binding together. Never retarget an already sealed Input.
func InvalidateDependency(task TaskGeneration, replacement *ResultRef) (TaskGeneration, *ResultRef, error) {
	if task.InputSealed {
		return TaskGeneration{}, nil, model.TransitionError(model.ErrorStaleInput)
	}
	if task.Status != model.TaskStatusReady || task.CurrentResult != nil {
		return TaskGeneration{}, nil, model.TransitionError(model.ErrorConflict)
	}
	if replacement != nil {
		if !replacement.valid() {
			return TaskGeneration{}, nil, model.TransitionError(model.ErrorInvalidArgument)
		}
		binding := *replacement
		return task, &binding, nil
	}
	task.Status = model.TaskStatusWaiting
	return task, nil, nil
}

// TaskRework targets the exact rejected version and supplies the feedback to
// include in the new Input digest (v4.1 §3/§4/§6, P0-1 §2.1/§2.4).
type TaskRework struct {
	TaskID             model.ID
	ExpectedGeneration model.Generation
	NextGeneration     model.Generation
	Rejected           ResultRef
	Reason             string
	Acceptance         string
}

// ReopenTask creates a waiting generation without editing any history.
// authorized is the caller's locked authorization decision for the current
// workflow, round and graph revision. Persist with the feedback and recomputed
// bindings in that transaction. A cancelled workflow cannot be reopened here.
func ReopenTask(current TaskGeneration, request TaskRework, authorized bool) (TaskGeneration, error) {
	if !authorized {
		return TaskGeneration{}, model.TransitionError(model.ErrorPermissionDenied)
	}
	if _, err := model.ParseID(string(request.TaskID)); err != nil || !request.Rejected.valid() ||
		request.ExpectedGeneration < 0 || strings.TrimSpace(request.Reason) == "" || strings.TrimSpace(request.Acceptance) == "" {
		return TaskGeneration{}, model.TransitionError(model.ErrorInvalidArgument)
	}
	if current.Status != model.TaskStatusSucceeded && current.Status != model.TaskStatusFailed ||
		request.TaskID != current.TaskID || request.ExpectedGeneration != current.Generation ||
		request.NextGeneration <= current.Generation || current.CurrentResult == nil || request.Rejected != *current.CurrentResult {
		return TaskGeneration{}, model.TransitionError(model.ErrorConflict)
	}
	return TaskGeneration{TaskID: current.TaskID, Generation: request.NextGeneration, Status: model.TaskStatusWaiting}, nil
}
