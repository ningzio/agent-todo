package contract

import "slices"

// ShrinkTrace applies delta debugging while preserving a caller-provided
// failure predicate. The returned slice is a copy and the input is unchanged.
func ShrinkTrace(events []TraceEvent, stillFails func([]TraceEvent) bool) []TraceEvent {
	current := append([]TraceEvent(nil), events...)
	if stillFails == nil || !stillFails(current) {
		return current
	}
	granularity := 2
	for len(current) >= 2 {
		chunkSize := (len(current) + granularity - 1) / granularity
		reduced := false
		for start := 0; start < len(current); start += chunkSize {
			end := min(start+chunkSize, len(current))
			candidate := make([]TraceEvent, 0, len(current)-(end-start))
			candidate = append(candidate, current[:start]...)
			candidate = append(candidate, current[end:]...)
			if stillFails(candidate) {
				current = candidate
				granularity = max(granularity-1, 2)
				reduced = true
				break
			}
		}
		if reduced {
			continue
		}
		if granularity >= len(current) {
			break
		}
		granularity = min(granularity*2, len(current))
	}
	return current
}

// ShrinkCounterexample minimizes a trace while retaining its first rule
// violation, so failure reports identify the smallest reproducing evidence.
func ShrinkCounterexample(rule string, events []TraceEvent) []TraceEvent {
	violations := checkRule(rule, events)
	if len(violations) == 0 {
		return append([]TraceEvent(nil), events...)
	}
	target := violations[0]
	return ShrinkTrace(events, func(candidate []TraceEvent) bool {
		return slices.Contains(checkRule(rule, candidate), target)
	})
}
