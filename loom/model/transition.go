package model

import "fmt"

// TransitionMatrix is an immutable lookup table for one typed lifecycle.
// The caller owns the input slices, and returned state/edge slices are copies.
type TransitionMatrix[T ~string] struct {
	states  []T
	allowed map[T]map[T]struct{}
}

// NewTransitionMatrix validates and builds a closed transition table.
func NewTransitionMatrix[T ~string](states []T, transitions map[T][]T) (*TransitionMatrix[T], error) {
	stateSet := make(map[T]struct{}, len(states))
	for _, state := range states {
		if _, duplicate := stateSet[state]; duplicate {
			return nil, fmt.Errorf("duplicate state %q", state)
		}
		stateSet[state] = struct{}{}
	}
	allowed := make(map[T]map[T]struct{}, len(transitions))
	for from, targets := range transitions {
		if _, ok := stateSet[from]; !ok {
			return nil, fmt.Errorf("transition source %q is not registered", from)
		}
		allowed[from] = make(map[T]struct{}, len(targets))
		for _, to := range targets {
			if _, ok := stateSet[to]; !ok {
				return nil, fmt.Errorf("transition target %q is not registered", to)
			}
			if _, duplicate := allowed[from][to]; duplicate {
				return nil, fmt.Errorf("duplicate transition %q -> %q", from, to)
			}
			allowed[from][to] = struct{}{}
		}
	}
	return &TransitionMatrix[T]{states: append([]T(nil), states...), allowed: allowed}, nil
}

// States returns the registered states in declaration order.
func (matrix *TransitionMatrix[T]) States() []T {
	return append([]T(nil), matrix.states...)
}

// TransitionsFrom returns the legal targets in declaration order.
func (matrix *TransitionMatrix[T]) TransitionsFrom(from T) []T {
	targets := matrix.allowed[from]
	result := make([]T, 0, len(targets))
	for _, state := range matrix.states {
		if _, ok := targets[state]; ok {
			result = append(result, state)
		}
	}
	return result
}

// Allows reports whether one registered source can transition to one target.
func (matrix *TransitionMatrix[T]) Allows(from, to T) bool {
	if !matrix.isKnown(from) || !matrix.isKnown(to) {
		return false
	}
	_, ok := matrix.allowed[from][to]
	return ok
}

// Check returns invalid_argument for an unknown state and the registered conflict
// code for a known but disallowed transition.
func (matrix *TransitionMatrix[T]) Check(from, to T) error {
	if !matrix.isKnown(from) || !matrix.isKnown(to) {
		return TransitionError(ErrorInvalidArgument)
	}
	if matrix.Allows(from, to) {
		return nil
	}
	return TransitionError(ErrorConflict)
}

// TransitionError returns a registered domain failure before transport tracing.
func TransitionError(code ErrorCode) error {
	appError, err := NewAppError(code, "", nil)
	if err != nil {
		return err
	}
	return appError
}

func (matrix *TransitionMatrix[T]) isKnown(value T) bool {
	for _, state := range matrix.states {
		if state == value {
			return true
		}
	}
	return false
}

// View returns a separate handle to the read-only table. Its private storage
// never changes, and replacing the handle cannot replace the original matrix.
func (matrix TransitionMatrix[T]) View() *TransitionMatrix[T] { return &matrix }
