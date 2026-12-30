package agent

import (
	"time"

	"github.com/ningzio/agent-todo/loom/model"
)

// SuggestedOAuthFreshness is the 30-second starting recommendation in P0-1 §3.
// It remains unfrozen until measured against the OAuth authority and revocation barrier.
const SuggestedOAuthFreshness = 30 * time.Second

var (
	instanceMatrix = mustMatrix(model.AllAgentInstanceStatuses(), map[model.AgentInstanceStatus][]model.AgentInstanceStatus{
		model.AgentInstanceStatusRegistered:  {model.AgentInstanceStatusActive, model.AgentInstanceStatusQuarantined, model.AgentInstanceStatusRevoked},
		model.AgentInstanceStatusActive:      {model.AgentInstanceStatusQuarantined, model.AgentInstanceStatusRevoked},
		model.AgentInstanceStatusQuarantined: {model.AgentInstanceStatusActive, model.AgentInstanceStatusRevoked},
	})
	grantMatrix = mustMatrix(model.AllGrantStatuses(), map[model.GrantStatus][]model.GrantStatus{
		model.GrantStatusActive:  {model.GrantStatusRevoked, model.GrantStatusSuperseded},
		model.GrantStatusRevoked: {model.GrantStatusSuperseded},
	})
	ceilingMatrix = mustMatrix(model.AllCeilingStatuses(), map[model.CeilingStatus][]model.CeilingStatus{
		model.CeilingStatusActive:  {model.CeilingStatusRevoked, model.CeilingStatusSuperseded},
		model.CeilingStatusRevoked: {model.CeilingStatusSuperseded},
	})
)

func mustMatrix[T ~string](states []T, edges map[T][]T) *model.TransitionMatrix[T] {
	matrix, err := model.NewTransitionMatrix(states, edges)
	if err != nil {
		panic(err)
	}
	return matrix
}

// AgentInstanceTransitionMatrix returns the immutable instance lifecycle lookup.
func AgentInstanceTransitionMatrix() *model.TransitionMatrix[model.AgentInstanceStatus] {
	return instanceMatrix
}

// GrantTransitionMatrix returns the immutable soft-revocation lookup.
func GrantTransitionMatrix() *model.TransitionMatrix[model.GrantStatus] { return grantMatrix }

// CeilingTransitionMatrix returns the immutable credential-ceiling lookup.
func CeilingTransitionMatrix() *model.TransitionMatrix[model.CeilingStatus] { return ceilingMatrix }

// CheckAgentInstanceTransition validates an instance status change.
func CheckAgentInstanceTransition(from, to model.AgentInstanceStatus) error {
	return instanceMatrix.Check(from, to)
}

// CheckGrantTransition validates a grant status change.
func CheckGrantTransition(from, to model.GrantStatus) error { return grantMatrix.Check(from, to) }

// CheckCeilingTransition validates a credential-ceiling status change.
func CheckCeilingTransition(from, to model.CeilingStatus) error { return ceilingMatrix.Check(from, to) }
