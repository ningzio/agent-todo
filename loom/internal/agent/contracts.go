package agent

import (
	"time"

	"github.com/ningzio/agent-todo/loom/model"
)

// SuggestedOAuthFreshness is the 30-second starting recommendation in v4.1 §5 and P0-1 §3.
// It remains unfrozen until measured against the OAuth authority and revocation barrier.
const SuggestedOAuthFreshness = 30 * time.Second

// Instance and ceiling lifecycles follow v4.1 §5–6 and P0-1 §2.4.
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
	return instanceMatrix.View()
}

// GrantTransitionMatrix covers a single generation (v4.1 §6, P0-1 §2.3–2.4).
// Supersession never reactivates a tombstone. Use ReauthorizeGrant across generations.
func GrantTransitionMatrix() *model.TransitionMatrix[model.GrantStatus] { return grantMatrix.View() }

// CeilingTransitionMatrix returns the immutable credential-ceiling lookup.
func CeilingTransitionMatrix() *model.TransitionMatrix[model.CeilingStatus] {
	return ceilingMatrix.View()
}

// CheckAgentInstanceTransition validates an instance status change.
func CheckAgentInstanceTransition(from, to model.AgentInstanceStatus) error {
	return instanceMatrix.Check(from, to)
}

// CheckGrantTransition validates a grant status change.
func CheckGrantTransition(from, to model.GrantStatus) error { return grantMatrix.Check(from, to) }

// CheckCeilingTransition validates a credential-ceiling status change.
func CheckCeilingTransition(from, to model.CeilingStatus) error { return ceilingMatrix.Check(from, to) }

// GrantGeneration combines the stable guard key and grant identity with the
// versions checked under the exclusive barrier (v4.1 §5–7, P0-1 §2.1/§2.3).
type GrantGeneration struct {
	OwnerID    model.ID
	SubjectKey string
	ScopeKey   string
	GrantID    model.ID
	Generation model.Generation
	Version    model.Version
	Status     model.GrantStatus
}

// ReauthorizeGrant validates an authorized SetGrant against the locked tombstone.
// Only the generation, version and status may change. The guard and grant ID
// survive revocation. Old bindings still fail their generation/version checks.
func ReauthorizeGrant(current, next GrantGeneration, expected model.Version) error {
	if _, err := model.ParseID(string(current.OwnerID)); err != nil || current.SubjectKey == "" || current.ScopeKey == "" {
		return model.TransitionError(model.ErrorInvalidArgument)
	}
	if _, err := model.ParseID(string(current.GrantID)); err != nil || current.Generation < 0 || current.Version < 0 {
		return model.TransitionError(model.ErrorInvalidArgument)
	}
	if current.Status != model.GrantStatusRevoked || next.Status != model.GrantStatusActive ||
		current.OwnerID != next.OwnerID || current.SubjectKey != next.SubjectKey ||
		current.ScopeKey != next.ScopeKey || current.GrantID != next.GrantID ||
		current.Version != expected || next.Version <= current.Version || next.Generation <= current.Generation {
		return model.TransitionError(model.ErrorConflict)
	}
	return nil
}
