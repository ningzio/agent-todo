package graph

import "github.com/ningzio/agent-todo/loom/model"

// The matrices encode the lifecycle draft in v4.1 §4 and P0-1 §2.4.
// Terminal Task results, cancelled-workflow effects and old-round immutability remain distinct.
var (
	workflowMatrix = mustMatrix(model.AllWorkflowStatuses(), map[model.WorkflowStatus][]model.WorkflowStatus{
		model.WorkflowStatusOpen:    {model.WorkflowStatusRunning},
		model.WorkflowStatusRunning: {model.WorkflowStatusSucceeded, model.WorkflowStatusFailed, model.WorkflowStatusCancelled},
	})
	taskMatrix = mustMatrix(model.AllTaskStatuses(), map[model.TaskStatus][]model.TaskStatus{
		model.TaskStatusWaiting:         {model.TaskStatusReady, model.TaskStatusCancelled},
		model.TaskStatusReady:           {model.TaskStatusRunning, model.TaskStatusCancelled},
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
func WorkflowTransitionMatrix() *model.TransitionMatrix[model.WorkflowStatus] { return workflowMatrix }

// TaskTransitionMatrix returns the immutable task transition lookup.
func TaskTransitionMatrix() *model.TransitionMatrix[model.TaskStatus] { return taskMatrix }

// AttemptTransitionMatrix returns the immutable attempt/lease transition lookup.
func AttemptTransitionMatrix() *model.TransitionMatrix[model.AttemptStatus] { return attemptMatrix }

// RoundTransitionMatrix returns the draft round transition lookup.
func RoundTransitionMatrix() *model.TransitionMatrix[model.RoundStatus] { return roundMatrix }

// ResumeTransitionMatrix returns the draft resume/yield transition lookup.
func ResumeTransitionMatrix() *model.TransitionMatrix[model.ResumeStatus] { return resumeMatrix }

// AcceptanceTransitionMatrix returns the current-round acceptance lookup.
func AcceptanceTransitionMatrix() *model.TransitionMatrix[model.AcceptanceStatus] {
	return acceptanceMatrix
}

// IntegrationTransitionMatrix returns the candidate-generation transition lookup.
func IntegrationTransitionMatrix() *model.TransitionMatrix[model.IntegrationStatus] {
	return integrationMatrix
}

// CheckWorkflowTransition validates a workflow state change.
func CheckWorkflowTransition(from, to model.WorkflowStatus) error {
	return workflowMatrix.Check(from, to)
}

// CheckTaskTransition validates a task state change.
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
