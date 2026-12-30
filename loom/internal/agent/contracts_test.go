package agent

import (
	"errors"
	"testing"
	"time"

	"github.com/ningzio/agent-todo/loom/model"
)

func assertMatrixExhaustive[T ~string](t *testing.T, matrix *model.TransitionMatrix[T], edges map[T][]T) {
	t.Helper()
	want := make(map[[2]T]bool)
	for from, targets := range edges {
		for _, to := range targets {
			want[[2]T{from, to}] = true
		}
	}
	for _, from := range matrix.States() {
		for _, to := range matrix.States() {
			pair := [2]T{from, to}
			if matrix.Allows(from, to) != want[pair] {
				t.Errorf("transition %q -> %q has wrong matrix value", from, to)
			}
			err := matrix.Check(from, to)
			if want[pair] && err != nil {
				t.Errorf("legal transition %q -> %q returned %v", from, to, err)
			}
			if !want[pair] {
				var appError model.AppError
				if !errors.As(err, &appError) || appError.Code != model.ErrorConflict {
					t.Errorf("illegal transition %q -> %q error=%v, want conflict", from, to, err)
				}
			}
		}
	}
}

func TestAgentAuthorizationMatricesExhaustive(t *testing.T) {
	assertMatrixExhaustive(t, AgentInstanceTransitionMatrix(), map[model.AgentInstanceStatus][]model.AgentInstanceStatus{
		model.AgentInstanceStatusRegistered:  {model.AgentInstanceStatusActive, model.AgentInstanceStatusQuarantined, model.AgentInstanceStatusRevoked},
		model.AgentInstanceStatusActive:      {model.AgentInstanceStatusQuarantined, model.AgentInstanceStatusRevoked},
		model.AgentInstanceStatusQuarantined: {model.AgentInstanceStatusActive, model.AgentInstanceStatusRevoked},
	})
	assertMatrixExhaustive(t, GrantTransitionMatrix(), map[model.GrantStatus][]model.GrantStatus{
		model.GrantStatusActive:  {model.GrantStatusRevoked, model.GrantStatusSuperseded},
		model.GrantStatusRevoked: {model.GrantStatusSuperseded},
	})
	assertMatrixExhaustive(t, CeilingTransitionMatrix(), map[model.CeilingStatus][]model.CeilingStatus{
		model.CeilingStatusActive:  {model.CeilingStatusRevoked, model.CeilingStatusSuperseded},
		model.CeilingStatusRevoked: {model.CeilingStatusSuperseded},
	})
}

func TestSuggestedOAuthFreshness(t *testing.T) {
	if SuggestedOAuthFreshness != 30*time.Second {
		t.Fatalf("OAuth freshness candidate = %s, want 30s", SuggestedOAuthFreshness)
	}
}
