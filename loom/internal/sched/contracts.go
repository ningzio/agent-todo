package sched

import (
	"time"

	"github.com/ningzio/agent-todo/loom/model"
)

// SuggestedHeartbeatInterval and SuggestedLeaseDuration are the P0-1 §3 starting
// recommendations, marked pending measurement and freeze. Heartbeats do not extend progress.
const (
	SuggestedHeartbeatInterval = 15 * time.Second
	SuggestedLeaseDuration     = 60 * time.Second
)

var (
	assignmentMatrix = mustMatrix(model.AllAssignmentStatuses(), map[model.AssignmentStatus][]model.AssignmentStatus{
		model.AssignmentStatusOffered: {model.AssignmentStatusClaimed, model.AssignmentStatusExpired, model.AssignmentStatusRevoked, model.AssignmentStatusSuperseded},
	})
	subscriptionMatrix = mustMatrix(model.AllSubscriptionStatuses(), map[model.SubscriptionStatus][]model.SubscriptionStatus{
		model.SubscriptionStatusActive: {model.SubscriptionStatusExpired, model.SubscriptionStatusUnsubscribed},
	})
	slotMatrix = mustMatrix(model.AllSlotStatuses(), map[model.SlotStatus][]model.SlotStatus{
		model.SlotStatusFree:       {model.SlotStatusOccupied},
		model.SlotStatusOccupied:   {model.SlotStatusFree, model.SlotStatusQuarantine, model.SlotStatusUnknown},
		model.SlotStatusQuarantine: {model.SlotStatusFree},
		model.SlotStatusUnknown:    {model.SlotStatusFree},
	})
	budgetMatrix = mustMatrix(model.AllBudgetReservationStatuses(), map[model.BudgetReservationStatus][]model.BudgetReservationStatus{
		model.BudgetReservationStatusReserved: {model.BudgetReservationStatusUnknown, model.BudgetReservationStatusSettled, model.BudgetReservationStatusReleased},
		model.BudgetReservationStatusUnknown:  {model.BudgetReservationStatusSettled, model.BudgetReservationStatusReleased},
	})
)

func mustMatrix[T ~string](states []T, edges map[T][]T) *model.TransitionMatrix[T] {
	matrix, err := model.NewTransitionMatrix(states, edges)
	if err != nil {
		panic(err)
	}
	return matrix
}

// AssignmentTransitionMatrix returns the immutable push-dispatch lifecycle lookup.
func AssignmentTransitionMatrix() *model.TransitionMatrix[model.AssignmentStatus] {
	return assignmentMatrix.View()
}

// SubscriptionTransitionMatrix returns the immutable subscription lifecycle lookup.
func SubscriptionTransitionMatrix() *model.TransitionMatrix[model.SubscriptionStatus] {
	return subscriptionMatrix.View()
}

// SlotTransitionMatrix returns the immutable actual-resource lifecycle lookup.
func SlotTransitionMatrix() *model.TransitionMatrix[model.SlotStatus] { return slotMatrix.View() }

// BudgetReservationTransitionMatrix returns the immutable budget-ledger lookup.
func BudgetReservationTransitionMatrix() *model.TransitionMatrix[model.BudgetReservationStatus] {
	return budgetMatrix.View()
}

// CheckAssignmentTransition validates a push-dispatch status change.
func CheckAssignmentTransition(from, to model.AssignmentStatus) error {
	return assignmentMatrix.Check(from, to)
}

// CheckSubscriptionTransition validates a subscription status change.
func CheckSubscriptionTransition(from, to model.SubscriptionStatus) error {
	return subscriptionMatrix.Check(from, to)
}

// CheckSlotTransition validates an actual-resource status change.
func CheckSlotTransition(from, to model.SlotStatus) error { return slotMatrix.Check(from, to) }

// CheckBudgetReservationTransition validates a reservation status change.
func CheckBudgetReservationTransition(from, to model.BudgetReservationStatus) error {
	return budgetMatrix.Check(from, to)
}
