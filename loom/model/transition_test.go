package model

import (
	"errors"
	"reflect"
	"testing"
)

func TestTransitionMatrixConstructionAndLookup(t *testing.T) {
	states := []WorkflowStatus{WorkflowStatusOpen, WorkflowStatusRunning, WorkflowStatusCancelled}
	edges := map[WorkflowStatus][]WorkflowStatus{
		WorkflowStatusOpen:    {WorkflowStatusRunning},
		WorkflowStatusRunning: {WorkflowStatusCancelled},
	}
	matrix, err := NewTransitionMatrix(states, edges)
	if err != nil {
		t.Fatal(err)
	}
	states[0] = WorkflowStatusFailed
	edges[WorkflowStatusOpen][0] = WorkflowStatusFailed
	if got := matrix.States(); !reflect.DeepEqual(got, []WorkflowStatus{WorkflowStatusOpen, WorkflowStatusRunning, WorkflowStatusCancelled}) {
		t.Fatalf("matrix retained caller state slices: %v", got)
	}
	if got := matrix.TransitionsFrom(WorkflowStatusOpen); !reflect.DeepEqual(got, []WorkflowStatus{WorkflowStatusRunning}) {
		t.Fatalf("matrix retained caller edge slices: %v", got)
	}
	if !matrix.Allows(WorkflowStatusOpen, WorkflowStatusRunning) || matrix.Allows(WorkflowStatusOpen, WorkflowStatusOpen) {
		t.Fatal("matrix lookup returned an incorrect legal/illegal pair")
	}
	if got := matrix.TransitionsFrom(WorkflowStatusFailed); len(got) != 0 {
		t.Fatalf("unknown state has outgoing transitions: %v", got)
	}

	view := matrix.View()
	view.States()[0] = WorkflowStatusFailed
	targets := view.TransitionsFrom(WorkflowStatusOpen)
	targets[0] = WorkflowStatusFailed
	if got := matrix.TransitionsFrom(WorkflowStatusOpen); !reflect.DeepEqual(got, []WorkflowStatus{WorkflowStatusRunning}) {
		t.Fatalf("caller mutated matrix through a view: %v", got)
	}
}

func TestTransitionMatrixRejectsMalformedDefinitions(t *testing.T) {
	validStates := []WorkflowStatus{WorkflowStatusOpen, WorkflowStatusRunning}
	validEdges := map[WorkflowStatus][]WorkflowStatus{WorkflowStatusOpen: {WorkflowStatusRunning}}
	for name, test := range map[string]struct {
		states []WorkflowStatus
		edges  map[WorkflowStatus][]WorkflowStatus
	}{
		"duplicate state": {[]WorkflowStatus{WorkflowStatusOpen, WorkflowStatusOpen}, nil},
		"unknown source":  {validStates, map[WorkflowStatus][]WorkflowStatus{WorkflowStatusFailed: {WorkflowStatusRunning}}},
		"unknown target":  {validStates, map[WorkflowStatus][]WorkflowStatus{WorkflowStatusOpen: {WorkflowStatusFailed}}},
		"duplicate edge":  {validStates, map[WorkflowStatus][]WorkflowStatus{WorkflowStatusOpen: {WorkflowStatusRunning, WorkflowStatusRunning}}},
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := NewTransitionMatrix(test.states, test.edges); err == nil {
				t.Fatal("malformed transition definition was accepted")
			}
		})
	}
	if _, err := NewTransitionMatrix(validStates, validEdges); err != nil {
		t.Fatalf("valid matrix rejected: %v", err)
	}
}

func TestTransitionMatrixCheckUsesConflictAndInvalidArgument(t *testing.T) {
	matrix, err := NewTransitionMatrix(
		[]TaskStatus{TaskStatusWaiting, TaskStatusReady},
		map[TaskStatus][]TaskStatus{TaskStatusWaiting: {TaskStatusReady}},
	)
	if err != nil {
		t.Fatal(err)
	}
	if err := matrix.Check(TaskStatusWaiting, TaskStatusReady); err != nil {
		t.Fatalf("legal transition rejected: %v", err)
	}
	var appError AppError
	if err := matrix.Check(TaskStatusReady, TaskStatusWaiting); !errors.As(err, &appError) || appError.Code != ErrorConflict {
		t.Fatalf("known illegal transition error = %v, want conflict", err)
	}
	if err := matrix.Check(TaskStatus("unregistered"), TaskStatusReady); !errors.As(err, &appError) || appError.Code != ErrorInvalidArgument {
		t.Fatalf("unknown state error = %v, want invalid_argument", err)
	}
}
