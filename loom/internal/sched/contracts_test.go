package sched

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

func TestSchedulingAndResourceMatricesExhaustive(t *testing.T) {
	assertMatrixExhaustive(t, AssignmentTransitionMatrix(), map[model.AssignmentStatus][]model.AssignmentStatus{
		model.AssignmentStatusOffered: {model.AssignmentStatusClaimed, model.AssignmentStatusExpired, model.AssignmentStatusRevoked, model.AssignmentStatusSuperseded},
	})
	assertMatrixExhaustive(t, SubscriptionTransitionMatrix(), map[model.SubscriptionStatus][]model.SubscriptionStatus{
		model.SubscriptionStatusActive: {model.SubscriptionStatusExpired, model.SubscriptionStatusUnsubscribed},
	})
	assertMatrixExhaustive(t, SlotTransitionMatrix(), map[model.SlotStatus][]model.SlotStatus{
		model.SlotStatusFree:       {model.SlotStatusOccupied},
		model.SlotStatusOccupied:   {model.SlotStatusFree, model.SlotStatusQuarantine, model.SlotStatusUnknown},
		model.SlotStatusQuarantine: {model.SlotStatusFree},
		model.SlotStatusUnknown:    {model.SlotStatusFree},
	})
	assertMatrixExhaustive(t, BudgetReservationTransitionMatrix(), map[model.BudgetReservationStatus][]model.BudgetReservationStatus{
		model.BudgetReservationStatusReserved: {model.BudgetReservationStatusUnknown, model.BudgetReservationStatusSettled, model.BudgetReservationStatusReleased},
		model.BudgetReservationStatusUnknown:  {model.BudgetReservationStatusSettled, model.BudgetReservationStatusReleased},
	})
}

func TestSuggestedHeartbeatAndLeaseDurations(t *testing.T) {
	if SuggestedHeartbeatInterval != 15*time.Second || SuggestedLeaseDuration != 60*time.Second {
		t.Fatalf("heartbeat/lease candidates = %s/%s, want 15s/60s", SuggestedHeartbeatInterval, SuggestedLeaseDuration)
	}
}
