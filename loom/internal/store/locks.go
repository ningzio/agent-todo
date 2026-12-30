package store

import (
	"encoding/hex"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/ningzio/agent-todo/loom/model"
)

// LockRank is the global lock level selected from v4.1 §6 and P0-1 §2.3.
type LockRank uint8

const (
	LockRankAuthorization LockRank = iota + 1
	LockRankWorkflow
	LockRankAgentAndPhysical
	LockRankBudget
	LockRankTaskObjects
	LockRankEventCounter
)

// LockKind distinguishes objects while retaining one declared rank order.
type LockKind string

const (
	LockKindAuthorization LockKind = "authorization"
	LockKindWorkflow      LockKind = "workflow"
	LockKindAgentInstance LockKind = "agent_instance"
	LockKindPhysicalSlot  LockKind = "physical_slot"
	LockKindBudget        LockKind = "budget"
	LockKindTask          LockKind = "task"
	LockKindDispatch      LockKind = "dispatch"
	LockKindSubscription  LockKind = "subscription"
	LockKindObject        LockKind = "object"
	LockKindEventCounter  LockKind = "event_counter"
)

// LockOrderGroup declares the total rank and within-rank kind ordering.
type LockOrderGroup struct {
	Rank  LockRank
	Kinds []LockKind
}

var lockOrder = []LockOrderGroup{
	{Rank: LockRankAuthorization, Kinds: []LockKind{LockKindAuthorization}},
	{Rank: LockRankWorkflow, Kinds: []LockKind{LockKindWorkflow}},
	{Rank: LockRankAgentAndPhysical, Kinds: []LockKind{LockKindAgentInstance, LockKindPhysicalSlot}},
	{Rank: LockRankBudget, Kinds: []LockKind{LockKindBudget}},
	{Rank: LockRankTaskObjects, Kinds: []LockKind{LockKindDispatch, LockKindObject, LockKindSubscription, LockKindTask}},
	{Rank: LockRankEventCounter, Kinds: []LockKind{LockKindEventCounter}},
}

var ErrInvalidLockKey = errors.New("invalid lock key")

// LockKey contains owner scope in its canonical encoded representation.
type LockKey struct {
	owner       model.ID
	kind        LockKind
	rank        LockRank
	businessKey string
}

// LockOrder returns a defensive copy of the declared global lock order.
func LockOrder() []LockOrderGroup {
	result := make([]LockOrderGroup, len(lockOrder))
	for index, group := range lockOrder {
		result[index] = LockOrderGroup{Rank: group.Rank, Kinds: append([]LockKind(nil), group.Kinds...)}
	}
	return result
}

// NewLockKey creates an owner-scoped, unambiguous lock key.
func NewLockKey(owner model.ID, kind LockKind, businessKey string) (LockKey, error) {
	if _, err := model.ParseID(string(owner)); err != nil {
		return LockKey{}, fmt.Errorf("%w: owner is invalid", ErrInvalidLockKey)
	}
	rank, ok := rankForKind(kind)
	if !ok || businessKey == "" || !utf8.ValidString(businessKey) {
		return LockKey{}, ErrInvalidLockKey
	}
	return LockKey{owner: owner, kind: kind, rank: rank, businessKey: businessKey}, nil
}

// ParseLockKey parses and canonicalizes a serialized lock key.
func ParseLockKey(encoded string) (LockKey, error) {
	parts := strings.Split(encoded, "/")
	if len(parts) != 5 || parts[0] != "lk1" {
		return LockKey{}, ErrInvalidLockKey
	}
	rankValue, err := strconv.ParseUint(parts[1], 10, 8)
	if err != nil || len(parts[1]) != 2 || fmt.Sprintf("%02d", rankValue) != parts[1] {
		return LockKey{}, ErrInvalidLockKey
	}
	owner, err := model.ParseID(parts[2])
	if err != nil {
		return LockKey{}, fmt.Errorf("%w: owner is invalid", ErrInvalidLockKey)
	}
	kind := LockKind(parts[3])
	rank, ok := rankForKind(kind)
	if !ok || uint64(rank) != rankValue {
		return LockKey{}, ErrInvalidLockKey
	}
	keyBytes, err := hex.DecodeString(parts[4])
	if err != nil || len(keyBytes) == 0 || !utf8.Valid(keyBytes) {
		return LockKey{}, ErrInvalidLockKey
	}
	key, err := NewLockKey(owner, kind, string(keyBytes))
	if err != nil || key.String() != encoded {
		return LockKey{}, ErrInvalidLockKey
	}
	return key, nil
}

// Owner returns the owner scope embedded in the lock key.
func (key LockKey) Owner() model.ID { return key.owner }

// Kind returns the object's stable lock kind.
func (key LockKey) Kind() LockKind { return key.kind }

// Rank returns the key's position in the global lock order.
func (key LockKey) Rank() LockRank { return key.rank }

// BusinessKey returns the normalized stable key within the owner scope.
func (key LockKey) BusinessKey() string { return key.businessKey }

// String encodes version, rank, owner, kind and business key in order.
// Lowercase hex preserves bytewise business-key order and avoids delimiter ambiguity.
func (key LockKey) String() string {
	return fmt.Sprintf("lk1/%02d/%s/%s/%s", key.rank, key.owner, key.kind, hex.EncodeToString([]byte(key.businessKey)))
}

// CompareLockKeys applies the declared total order. Equal keys return zero.
func CompareLockKeys(left, right LockKey) int {
	if left.rank < right.rank {
		return -1
	}
	if left.rank > right.rank {
		return 1
	}
	if result := strings.Compare(string(left.owner), string(right.owner)); result != 0 {
		return result
	}
	if result := strings.Compare(string(left.kind), string(right.kind)); result != 0 {
		return result
	}
	return strings.Compare(left.businessKey, right.businessKey)
}

// CompareEncodedLockKeys parses two keys and compares them by the declared order.
func CompareEncodedLockKeys(left, right string) (int, error) {
	leftKey, err := ParseLockKey(left)
	if err != nil {
		return 0, err
	}
	rightKey, err := ParseLockKey(right)
	if err != nil {
		return 0, err
	}
	return CompareLockKeys(leftKey, rightKey), nil
}

func rankForKind(kind LockKind) (LockRank, bool) {
	for _, group := range lockOrder {
		for _, candidate := range group.Kinds {
			if candidate == kind {
				return group.Rank, true
			}
		}
	}
	return 0, false
}
