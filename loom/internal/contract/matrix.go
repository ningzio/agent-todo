package contract

import (
	"fmt"
	"slices"
)

// RuntimeMatrix exposes only the behavior needed to compare a candidate
// implementation with the independent matrix inventory.
type RuntimeMatrix struct {
	ID     string
	States []string
	Allows func(from, to string) bool
	Check  func(from, to string) (code string, hasError bool)
}

// MatrixCoverage is the exhaustive probe count for one transition machine.
// Legal and illegal pair counts are reported separately because they detect
// different classes of regression.
type MatrixCoverage struct {
	ID                 string  `json:"id"`
	States             int     `json:"states"`
	LegalPairsTested   int     `json:"legal_pairs_tested"`
	LegalPairsTotal    int     `json:"legal_pairs_total"`
	IllegalPairsTested int     `json:"illegal_pairs_tested"`
	IllegalPairsTotal  int     `json:"illegal_pairs_total"`
	LegalPercent       float64 `json:"legal_percent"`
	IllegalPercent     float64 `json:"illegal_percent"`
	UnknownProbeTested bool    `json:"unknown_probe_tested"`
}

// MatrixMismatch describes a candidate matrix that differs from its contract
// inventory or returns the wrong domain error.
type MatrixMismatch struct {
	Matrix string
	Pair   [2]string
	Want   string
	Got    string
}

func (m MatrixMismatch) Error() string {
	return fmt.Sprintf("matrix %s transition %q -> %q: got %s, want %s", m.Matrix, m.Pair[0], m.Pair[1], m.Got, m.Want)
}

// MeasureMatrix exhaustively probes each registered pair. It returns coverage
// counts plus any semantic mismatches independently of the coverage percentage.
func MeasureMatrix(spec MatrixSpec, runtime RuntimeMatrix) (MatrixCoverage, []error) {
	report := MatrixCoverage{ID: spec.ID, States: len(spec.States)}
	var failures []error
	if runtime.ID != spec.ID {
		failures = append(failures, fmt.Errorf("matrix id %q does not match %q", runtime.ID, spec.ID))
	}
	if runtime.Allows == nil || runtime.Check == nil {
		return report, append(failures, fmt.Errorf("matrix %q is missing runtime probes", spec.ID))
	}
	if !sameStrings(runtime.States, spec.States) {
		failures = append(failures, MatrixMismatch{Matrix: spec.ID, Want: fmt.Sprintf("states %v", spec.States), Got: fmt.Sprintf("states %v", runtime.States)})
	}
	legal := make(map[[2]string]struct{}, len(spec.Legal))
	for _, edge := range spec.Legal {
		legal[edge] = struct{}{}
	}
	allPairs := len(spec.States) * len(spec.States)
	report.LegalPairsTotal = len(legal)
	report.IllegalPairsTotal = allPairs - len(legal)
	for _, from := range spec.States {
		for _, to := range spec.States {
			pair := [2]string{from, to}
			_, wantAllowed := legal[pair]
			gotAllowed := runtime.Allows(from, to)
			code, hasError := runtime.Check(from, to)
			if wantAllowed {
				report.LegalPairsTested++
				if !gotAllowed || hasError {
					failures = append(failures, MatrixMismatch{Matrix: spec.ID, Pair: pair, Want: "allowed with no error", Got: fmt.Sprintf("allowed=%t error=%s", gotAllowed, code)})
				}
			} else {
				report.IllegalPairsTested++
				if gotAllowed || !hasError || code != "conflict" {
					failures = append(failures, MatrixMismatch{Matrix: spec.ID, Pair: pair, Want: "rejected with conflict", Got: fmt.Sprintf("allowed=%t error=%s", gotAllowed, code)})
				}
			}
		}
	}
	if report.LegalPairsTotal != 0 {
		report.LegalPercent = percentage(report.LegalPairsTested, report.LegalPairsTotal)
	}
	if report.IllegalPairsTotal != 0 {
		report.IllegalPercent = percentage(report.IllegalPairsTested, report.IllegalPairsTotal)
	}
	unknownCode, unknownError := runtime.Check("__unknown_contract_state__", spec.States[0])
	report.UnknownProbeTested = unknownError && unknownCode == "invalid_argument"
	if !report.UnknownProbeTested {
		failures = append(failures, MatrixMismatch{Matrix: spec.ID, Pair: [2]string{"__unknown_contract_state__", spec.States[0]}, Want: "rejected with invalid_argument", Got: fmt.Sprintf("error=%s", unknownCode)})
	}
	return report, failures
}

func sameStrings(left, right []string) bool {
	if len(left) != len(right) {
		return false
	}
	copyLeft := append([]string(nil), left...)
	copyRight := append([]string(nil), right...)
	slices.Sort(copyLeft)
	slices.Sort(copyRight)
	return slices.Equal(copyLeft, copyRight)
}

func percentage(covered, total int) float64 {
	return 100 * float64(covered) / float64(total)
}
