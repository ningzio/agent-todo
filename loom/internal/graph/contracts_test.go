package graph

import (
	"errors"
	"testing"

	"github.com/ningzio/agent-todo/loom/model"
)

func assertMatrixExhaustive[T ~string](t *testing.T, matrix *model.TransitionMatrix[T], expected map[[2]T]bool) {
	t.Helper()
	states := matrix.States()
	for _, from := range states {
		for _, to := range states {
			pair := [2]T{from, to}
			want := expected[pair]
			if got := matrix.Allows(from, to); got != want {
				t.Errorf("transition %q -> %q allowed=%t, want %t", from, to, got, want)
			}
			err := matrix.Check(from, to)
			if want && err != nil {
				t.Errorf("legal transition %q -> %q returned %v", from, to, err)
			}
			if !want {
				var appError model.AppError
				if !errors.As(err, &appError) || appError.Code != model.ErrorConflict {
					t.Errorf("illegal transition %q -> %q error=%v, want conflict", from, to, err)
				}
			}
		}
	}
	var unknown T = "unknown_status"
	var appError model.AppError
	if err := matrix.Check(unknown, states[0]); !errors.As(err, &appError) || appError.Code != model.ErrorInvalidArgument {
		t.Errorf("unknown state error=%v, want invalid_argument", err)
	}
}

func pairs[T comparable](edges map[T][]T) map[[2]T]bool {
	result := make(map[[2]T]bool)
	for from, targets := range edges {
		for _, to := range targets {
			result[[2]T{from, to}] = true
		}
	}
	return result
}

func TestWorkflowTaskAttemptAndRoundMatricesExhaustive(t *testing.T) {
	assertMatrixExhaustive(t, WorkflowTransitionMatrix(), pairs(map[model.WorkflowStatus][]model.WorkflowStatus{
		model.WorkflowStatusOpen:    {model.WorkflowStatusRunning},
		model.WorkflowStatusRunning: {model.WorkflowStatusSucceeded, model.WorkflowStatusFailed, model.WorkflowStatusCancelled},
	}))
	assertMatrixExhaustive(t, TaskTransitionMatrix(), pairs(map[model.TaskStatus][]model.TaskStatus{
		model.TaskStatusWaiting:         {model.TaskStatusReady, model.TaskStatusCancelled},
		model.TaskStatusReady:           {model.TaskStatusRunning, model.TaskStatusCancelled},
		model.TaskStatusRunning:         {model.TaskStatusReady, model.TaskStatusWaitingChildren, model.TaskStatusSucceeded, model.TaskStatusFailed, model.TaskStatusCancelled},
		model.TaskStatusWaitingChildren: {model.TaskStatusReady, model.TaskStatusCancelled},
	}))
	assertMatrixExhaustive(t, AttemptTransitionMatrix(), pairs(map[model.AttemptStatus][]model.AttemptStatus{
		model.AttemptStatusLeased:  {model.AttemptStatusRunning, model.AttemptStatusExpired, model.AttemptStatusRevoked},
		model.AttemptStatusRunning: {model.AttemptStatusCompleted, model.AttemptStatusFailed, model.AttemptStatusExpired, model.AttemptStatusRevoked, model.AttemptStatusSuspended},
	}))
	assertMatrixExhaustive(t, RoundTransitionMatrix(), pairs(map[model.RoundStatus][]model.RoundStatus{
		model.RoundStatusOpen:     {model.RoundStatusActive, model.RoundStatusSuperseded},
		model.RoundStatusActive:   {model.RoundStatusAccepted, model.RoundStatusSuperseded},
		model.RoundStatusAccepted: {model.RoundStatusSuperseded},
	}))
	assertMatrixExhaustive(t, ResumeTransitionMatrix(), pairs(map[model.ResumeStatus][]model.ResumeStatus{
		model.ResumeStatusWaiting: {model.ResumeStatusReady, model.ResumeStatusCancelled},
		model.ResumeStatusReady:   {model.ResumeStatusConsumed, model.ResumeStatusCancelled},
	}))
	assertMatrixExhaustive(t, AcceptanceTransitionMatrix(), pairs(map[model.AcceptanceStatus][]model.AcceptanceStatus{
		model.AcceptanceStatusAccepted: {model.AcceptanceStatusInvalidated},
	}))
	assertMatrixExhaustive(t, IntegrationTransitionMatrix(), pairs(map[model.IntegrationStatus][]model.IntegrationStatus{
		model.IntegrationStatusPlanning:    {model.IntegrationStatusIntegrating, model.IntegrationStatusConflict, model.IntegrationStatusSuperseded, model.IntegrationStatusBlocked},
		model.IntegrationStatusIntegrating: {model.IntegrationStatusTested, model.IntegrationStatusConflict, model.IntegrationStatusSuperseded, model.IntegrationStatusBlocked},
		model.IntegrationStatusTested:      {model.IntegrationStatusPromoted, model.IntegrationStatusConflict, model.IntegrationStatusSuperseded, model.IntegrationStatusBlocked},
		model.IntegrationStatusPromoted:    {model.IntegrationStatusCommitted, model.IntegrationStatusConflict, model.IntegrationStatusSuperseded, model.IntegrationStatusBlocked},
		model.IntegrationStatusConflict:    {model.IntegrationStatusSuperseded, model.IntegrationStatusBlocked},
	}))
}

func TestSuggestedTaskCountParameters(t *testing.T) {
	if SuggestedRoundTaskCountLimit != 8 || SuggestedWorkflowTaskCountLimit != 60 {
		t.Fatalf("task count candidates changed: round=%d workflow=%d", SuggestedRoundTaskCountLimit, SuggestedWorkflowTaskCountLimit)
	}
	if !SuggestedCountByPersistentTaskID || !SuggestedCountIncludesRootAndHistoricalRounds || !SuggestedRetriesAndReworkDoNotIncreaseTaskCount {
		t.Fatal("suggested persistent Task ID counting interpretation changed")
	}
}
