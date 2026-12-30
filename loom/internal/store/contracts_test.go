package store

import (
	"errors"
	"sort"
	"strings"
	"testing"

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

func TestEffectAndReconciliationMatricesExhaustive(t *testing.T) {
	assertMatrixExhaustive(t, EffectTransitionMatrix(), map[model.EffectStatus][]model.EffectStatus{
		model.EffectStatusPrepared: {model.EffectStatusInFlight, model.EffectStatusBlocked},
		model.EffectStatusInFlight: {model.EffectStatusConfirmed, model.EffectStatusUnknown, model.EffectStatusBlocked},
		model.EffectStatusUnknown:  {model.EffectStatusConfirmed, model.EffectStatusBlocked},
	})
	assertMatrixExhaustive(t, ReconciliationTransitionMatrix(), map[model.ReconciliationStatus][]model.ReconciliationStatus{
		model.ReconciliationStatusPending:    {model.ReconciliationStatusInProgress, model.ReconciliationStatusBlocked},
		model.ReconciliationStatusInProgress: {model.ReconciliationStatusResolved, model.ReconciliationStatusBlocked},
	})
}

func TestLockKeyOrderEncodingAndRoundTrip(t *testing.T) {
	owners := []model.ID{
		"550e8400-e29b-41d4-a716-446655440000",
		"550e8400-e29b-41d4-a716-446655440001",
	}
	kinds := []LockKind{
		LockKindAuthorization, LockKindWorkflow, LockKindAgentInstance, LockKindPhysicalSlot,
		LockKindBudget, LockKindTask, LockKindDispatch, LockKindSubscription, LockKindObject, LockKindEventCounter,
	}
	keys := make([]LockKey, 0, len(owners)*len(kinds)*2)
	encoded := make(map[string]bool)
	for _, owner := range owners {
		for _, kind := range kinds {
			for _, businessKey := range []string{"alpha", "zeta/with/delimiters"} {
				key, err := NewLockKey(owner, kind, businessKey)
				if err != nil {
					t.Fatal(err)
				}
				serialized := key.String()
				if encoded[serialized] {
					t.Fatalf("lock key collision: %s", serialized)
				}
				encoded[serialized] = true
				parsed, err := ParseLockKey(serialized)
				if err != nil {
					t.Fatalf("ParseLockKey(%q): %v", serialized, err)
				}
				if parsed.Owner() != owner || parsed.Kind() != kind || parsed.BusinessKey() != businessKey || parsed.Rank() != key.Rank() {
					t.Fatalf("lock key round trip mismatch: %#v != %#v", parsed, key)
				}
				keys = append(keys, key)
			}
		}
	}
	for leftIndex, left := range keys {
		for rightIndex, right := range keys {
			declared := CompareLockKeys(left, right)
			encodedOrder := strings.Compare(left.String(), right.String())
			if sign(declared) != sign(encodedOrder) {
				t.Fatalf("encoded order disagrees for %q and %q", left.String(), right.String())
			}
			if parsedOrder, err := CompareEncodedLockKeys(left.String(), right.String()); err != nil || sign(parsedOrder) != sign(declared) {
				t.Fatalf("encoded comparator disagreement for pair %d,%d: %d, %v", leftIndex, rightIndex, parsedOrder, err)
			}
			for thirdIndex, third := range keys {
				if CompareLockKeys(left, right) < 0 && CompareLockKeys(right, third) < 0 && CompareLockKeys(left, third) >= 0 {
					t.Fatalf("lock order cycle across indexes %d,%d,%d", leftIndex, rightIndex, thirdIndex)
				}
			}
		}
	}
	sort.Slice(keys, func(i, j int) bool { return CompareLockKeys(keys[i], keys[j]) < 0 })
	for index := 1; index < len(keys); index++ {
		if CompareLockKeys(keys[index-1], keys[index]) >= 0 {
			t.Fatalf("sorted lock order is not strictly increasing at %d", index)
		}
	}
}

func TestLockOrderDeclarationAndOwnerIsolation(t *testing.T) {
	groups := LockOrder()
	seen := make(map[LockKind]bool)
	for index, group := range groups {
		if index > 0 && groups[index-1].Rank >= group.Rank {
			t.Fatalf("lock ranks are not strictly increasing: %#v", groups)
		}
		for kindIndex, kind := range group.Kinds {
			if seen[kind] {
				t.Fatalf("duplicate lock kind %q", kind)
			}
			seen[kind] = true
			if rank, ok := rankForKind(kind); !ok || rank != group.Rank {
				t.Errorf("kind %q rank = %d,%t, want %d", kind, rank, ok, group.Rank)
			}
			if kindIndex > 0 && strings.Compare(string(group.Kinds[kindIndex-1]), string(kind)) >= 0 {
				t.Errorf("within-rank kinds are not in stable lexical order: %#v", group.Kinds)
			}
		}
	}
	if len(seen) != 10 {
		t.Fatalf("lock order contains %d kinds, want 10", len(seen))
	}
	one, err := NewLockKey(model.ID("550e8400-e29b-41d4-a716-446655440000"), LockKindTask, "same-task")
	if err != nil {
		t.Fatal(err)
	}
	two, err := NewLockKey(model.ID("550e8400-e29b-41d4-a716-446655440001"), LockKindTask, "same-task")
	if err != nil {
		t.Fatal(err)
	}
	if one.String() == two.String() || CompareLockKeys(one, two) == 0 {
		t.Fatal("equal task keys for separate owners collided")
	}
}

func TestLockKeyRejectsInvalidComponents(t *testing.T) {
	owner := model.ID("550e8400-e29b-41d4-a716-446655440000")
	for _, raw := range []string{"", "lk1/99/task/" + string(owner) + "/61", "lk1/06/" + string(owner) + "/task/61", "lk1/05/" + string(owner) + "/task/6"} {
		if _, err := ParseLockKey(raw); !errors.Is(err, ErrInvalidLockKey) {
			t.Errorf("ParseLockKey(%q) error=%v, want ErrInvalidLockKey", raw, err)
		}
	}
	if _, err := NewLockKey(owner, LockKindTask, ""); !errors.Is(err, ErrInvalidLockKey) {
		t.Errorf("empty business key error=%v", err)
	}
	if _, err := NewLockKey(owner, LockKind("unknown"), "task-1"); !errors.Is(err, ErrInvalidLockKey) {
		t.Errorf("unknown kind error=%v", err)
	}
}

func sign(value int) int {
	if value < 0 {
		return -1
	}
	if value > 0 {
		return 1
	}
	return 0
}
