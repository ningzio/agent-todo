package store

import "github.com/ningzio/agent-todo/loom/model"

// Effect and reconciliation work-status matrices preserve the per-object states
// and separate outcome/reason codes required by v4.1 §4/§6 and P0-1 §2.4.
var (
	effectMatrix = mustMatrix(model.AllEffectStatuses(), map[model.EffectStatus][]model.EffectStatus{
		model.EffectStatusPrepared: {model.EffectStatusInFlight, model.EffectStatusBlocked},
		model.EffectStatusInFlight: {model.EffectStatusConfirmed, model.EffectStatusUnknown, model.EffectStatusBlocked},
		model.EffectStatusUnknown:  {model.EffectStatusConfirmed, model.EffectStatusBlocked},
	})
	reconciliationMatrix = mustMatrix(model.AllReconciliationStatuses(), map[model.ReconciliationStatus][]model.ReconciliationStatus{
		model.ReconciliationStatusPending:    {model.ReconciliationStatusInProgress, model.ReconciliationStatusBlocked},
		model.ReconciliationStatusInProgress: {model.ReconciliationStatusResolved, model.ReconciliationStatusBlocked},
	})
)

func mustMatrix[T ~string](states []T, edges map[T][]T) *model.TransitionMatrix[T] {
	matrix, err := model.NewTransitionMatrix(states, edges)
	if err != nil {
		panic(err)
	}
	return matrix
}

// EffectTransitionMatrix returns the durable external-effect lifecycle lookup.
func EffectTransitionMatrix() *model.TransitionMatrix[model.EffectStatus] { return effectMatrix.View() }

// ReconciliationTransitionMatrix returns the reconciliation work-state lookup.
func ReconciliationTransitionMatrix() *model.TransitionMatrix[model.ReconciliationStatus] {
	return reconciliationMatrix.View()
}

// CheckEffectTransition validates an external-effect status change.
func CheckEffectTransition(from, to model.EffectStatus) error { return effectMatrix.Check(from, to) }

// CheckReconciliationTransition validates a reconciliation work-state change.
func CheckReconciliationTransition(from, to model.ReconciliationStatus) error {
	return reconciliationMatrix.Check(from, to)
}
