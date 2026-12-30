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
		model.TaskStatusReady:           {model.TaskStatusWaiting, model.TaskStatusRunning, model.TaskStatusCancelled},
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

func requireCode(t *testing.T, err error, code model.ErrorCode) {
	t.Helper()
	var app model.AppError
	if !errors.As(err, &app) || app.Code != code {
		t.Fatalf("got %v, want %s", err, code)
	}
}

func TestTaskTransitionViewIsolation(t *testing.T) {
	view := TaskTransitionMatrix()
	view.States()[0] = "bogus"
	view.TransitionsFrom(model.TaskStatusWaiting)[0] = "bogus"
	*view = model.TransitionMatrix[model.TaskStatus]{}
	fresh := TaskTransitionMatrix()
	if fresh.States()[0] != model.TaskStatusWaiting || fresh.TransitionsFrom(model.TaskStatusWaiting)[0] != model.TaskStatusReady {
		t.Fatal("caller mutated the shared transition table")
	}
	if err := CheckTaskTransition(model.TaskStatusWaiting, model.TaskStatusReady); err != nil {
		t.Fatal(err)
	}
}

func TestDependencyInvalidationBeforeAndAfterClaim(t *testing.T) {
	ready := TaskGeneration{TaskID: "550e8400-e29b-41d4-a716-446655440001", Generation: 2, Status: model.TaskStatusReady}
	waiting, binding, err := InvalidateDependency(ready, nil)
	want := ready
	want.Status = model.TaskStatusWaiting
	if err != nil || waiting != want || binding != nil {
		t.Fatalf("missing replacement: task=%+v binding=%v err=%v", waiting, binding, err)
	}
	replacement := ResultRef{ID: "550e8400-e29b-41d4-a716-446655440002", Version: 3}
	refreshed, binding, err := InvalidateDependency(ready, &replacement)
	if err != nil || refreshed != ready || binding == nil || *binding != replacement {
		t.Fatalf("replacement: task=%+v binding=%v err=%v", refreshed, binding, err)
	}
	_, _, err = InvalidateDependency(ready, &ResultRef{})
	requireCode(t, err, model.ErrorInvalidArgument)
	ready.InputSealed = true
	for _, status := range []model.TaskStatus{model.TaskStatusRunning, model.TaskStatusReady} {
		ready.Status = status
		for _, ref := range []*ResultRef{nil, &replacement} {
			_, _, err = InvalidateDependency(ready, ref)
			requireCode(t, err, model.ErrorStaleInput)
		}
	}
}

func TestExplicitTaskReworkPreservesHistory(t *testing.T) {
	result := ResultRef{ID: "550e8400-e29b-41d4-a716-446655440002", Version: 8}
	current := TaskGeneration{TaskID: "550e8400-e29b-41d4-a716-446655440001", Generation: 3, InputSealed: true, CurrentResult: &result}
	request := TaskRework{
		TaskID: current.TaskID, ExpectedGeneration: 3, NextGeneration: 4, Rejected: result,
		Reason: "missing evidence", Acceptance: "attach measured output",
	}
	for _, state := range []model.TaskStatus{model.TaskStatusSucceeded, model.TaskStatusFailed} {
		current.Status = state
		requireCode(t, CheckTaskTransition(state, model.TaskStatusWaiting), model.ErrorConflict)
		next, err := ReopenTask(current, request, true)
		if err != nil || next != (TaskGeneration{TaskID: current.TaskID, Generation: 4, Status: model.TaskStatusWaiting}) {
			t.Fatalf("reopen %s: %+v, %v", state, next, err)
		}
		if *current.CurrentResult != request.Rejected || current.Status != state || current.Generation != 3 {
			t.Fatal("reopen changed the previous generation or its historical Result")
		}
		_, err = ReopenTask(next, request, true)
		requireCode(t, err, model.ErrorConflict)
	}
	_, err := ReopenTask(current, request, false)
	requireCode(t, err, model.ErrorPermissionDenied)
	for name, mutate := range map[string]func(*TaskRework){
		"other task":       func(r *TaskRework) { r.TaskID = result.ID },
		"old request":      func(r *TaskRework) { r.ExpectedGeneration-- },
		"same generation":  func(r *TaskRework) { r.NextGeneration = current.Generation },
		"older generation": func(r *TaskRework) { r.NextGeneration = current.Generation - 1 },
		"wrong result":     func(r *TaskRework) { r.Rejected.ID = current.TaskID },
		"wrong version":    func(r *TaskRework) { r.Rejected.Version-- },
	} {
		t.Run(name, func(t *testing.T) {
			bad := request
			mutate(&bad)
			_, err := ReopenTask(current, bad, true)
			requireCode(t, err, model.ErrorConflict)
		})
	}
	for _, field := range []*string{&request.Reason, &request.Acceptance} {
		saved := *field
		*field = " "
		_, err = ReopenTask(current, request, true)
		requireCode(t, err, model.ErrorInvalidArgument)
		*field = saved
	}
	current.Status = model.TaskStatusCancelled
	_, err = ReopenTask(current, request, true)
	requireCode(t, err, model.ErrorConflict)
}
