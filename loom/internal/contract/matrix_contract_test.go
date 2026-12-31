package contract

import (
	"errors"
	"fmt"
	"testing"

	"github.com/ningzio/agent-todo/loom/internal/agent"
	"github.com/ningzio/agent-todo/loom/internal/graph"
	"github.com/ningzio/agent-todo/loom/internal/result"
	"github.com/ningzio/agent-todo/loom/internal/sched"
	"github.com/ningzio/agent-todo/loom/internal/store"
	"github.com/ningzio/agent-todo/loom/model"
)

func runtimeMatrix[T ~string](id string, matrix *model.TransitionMatrix[T]) RuntimeMatrix {
	states := matrix.States()
	stateNames := make([]string, len(states))
	for index, state := range states {
		stateNames[index] = string(state)
	}
	return RuntimeMatrix{
		ID:     id,
		States: stateNames,
		Allows: func(from, to string) bool { return matrix.Allows(T(from), T(to)) },
		Check: func(from, to string) (string, bool) {
			err := matrix.Check(T(from), T(to))
			if err == nil {
				return "", false
			}
			var appError model.AppError
			if errors.As(err, &appError) {
				return string(appError.Code), true
			}
			return "unexpected_error", true
		},
	}
}

func allRuntimeMatrices() []RuntimeMatrix {
	return []RuntimeMatrix{
		runtimeMatrix("workflow", graph.WorkflowTransitionMatrix()),
		runtimeMatrix("task", graph.TaskTransitionMatrix()),
		runtimeMatrix("attempt", graph.AttemptTransitionMatrix()),
		runtimeMatrix("round", graph.RoundTransitionMatrix()),
		runtimeMatrix("resume", graph.ResumeTransitionMatrix()),
		runtimeMatrix("acceptance", graph.AcceptanceTransitionMatrix()),
		runtimeMatrix("integration", graph.IntegrationTransitionMatrix()),
		runtimeMatrix("agent_instance", agent.AgentInstanceTransitionMatrix()),
		runtimeMatrix("grant", agent.GrantTransitionMatrix()),
		runtimeMatrix("ceiling", agent.CeilingTransitionMatrix()),
		runtimeMatrix("result", result.ResultTransitionMatrix()),
		runtimeMatrix("artifact", result.ArtifactTransitionMatrix()),
		runtimeMatrix("blob_upload", result.BlobUploadTransitionMatrix()),
		runtimeMatrix("assignment", sched.AssignmentTransitionMatrix()),
		runtimeMatrix("subscription", sched.SubscriptionTransitionMatrix()),
		runtimeMatrix("slot", sched.SlotTransitionMatrix()),
		runtimeMatrix("budget_reservation", sched.BudgetReservationTransitionMatrix()),
		runtimeMatrix("effect", store.EffectTransitionMatrix()),
		runtimeMatrix("reconciliation", store.ReconciliationTransitionMatrix()),
	}
}

func TestTransitionCoverageGate(t *testing.T) {
	manifest, err := LoadManifest()
	if err != nil {
		t.Fatal(err)
	}
	if err := manifest.Validate(); err != nil {
		t.Fatal(err)
	}
	if manifest.TransitionCoverageThresholdPct != 100 {
		t.Fatalf("contract transition threshold = %d%%, require the configured 100%% gate", manifest.TransitionCoverageThresholdPct)
	}
	if len(manifest.Matrices) != len(allRuntimeMatrices()) {
		t.Fatalf("contract inventory has %d matrices, runtime exposes %d", len(manifest.Matrices), len(allRuntimeMatrices()))
	}
	minimum := float64(manifest.TransitionCoverageThresholdPct)
	for _, observed := range allRuntimeMatrices() {
		spec, ok := manifest.Matrix(observed.ID)
		if !ok {
			t.Errorf("runtime matrix %q is absent from independent contract inventory", observed.ID)
			continue
		}
		report, failures := MeasureMatrix(spec, observed)
		legalCoverage := "n/a"
		if report.LegalPairsTotal > 0 {
			legalCoverage = fmt.Sprintf("%.1f%%", report.LegalPercent)
		}
		t.Logf("%s legal=%d/%d %s illegal=%d/%d %.1f%% unknown=%t", report.ID, report.LegalPairsTested, report.LegalPairsTotal, legalCoverage, report.IllegalPairsTested, report.IllegalPairsTotal, report.IllegalPercent, report.UnknownProbeTested)
		for _, failure := range failures {
			t.Error(failure)
		}
		if report.LegalPairsTotal > 0 && report.LegalPercent < minimum || report.IllegalPairsTotal > 0 && report.IllegalPercent < minimum || !report.UnknownProbeTested {
			t.Errorf("%s coverage is below the configured %.0f%% threshold", report.ID, minimum)
		}
	}
	for _, expected := range manifest.Matrices {
		found := false
		for _, observed := range allRuntimeMatrices() {
			found = found || expected.ID == observed.ID
		}
		if !found {
			t.Errorf("contract matrix %q has no runtime adapter", expected.ID)
		}
	}
}

func TestMatrixCoverageRejectsMutation(t *testing.T) {
	spec := MatrixSpec{ID: "test", States: []string{"open", "closed"}, Legal: [][2]string{{"open", "closed"}}}
	observed := RuntimeMatrix{
		ID: "test", States: []string{"open", "closed"},
		Allows: func(from, to string) bool { return from != to },
		Check: func(from, to string) (string, bool) {
			if from == "__unknown_contract_state__" {
				return "invalid_argument", true
			}
			if from == "open" && to == "closed" {
				return "", false
			}
			return "conflict", true
		},
	}
	_, failures := MeasureMatrix(spec, observed)
	want := MatrixMismatch{Matrix: "test", Pair: [2]string{"closed", "open"}, Want: "rejected with conflict", Got: "allowed=true error=conflict"}
	if len(failures) != 1 || !errors.Is(failures[0], want) {
		t.Fatalf("expected %v, got %v", want, failures)
	}
}

func TestManifestHasTwentyNamedHardScenarios(t *testing.T) {
	manifest, err := LoadManifest()
	if err != nil {
		t.Fatal(err)
	}
	want := []string{"A1", "A2", "A3", "A4", "B1", "B2", "B3", "B4", "B5", "B6", "C1", "C2", "C3", "C4", "C5", "C6", "D1", "D2", "D3", "D4"}
	if len(manifest.Scenarios) != len(want) {
		t.Fatalf("scenario count = %d, want %d", len(manifest.Scenarios), len(want))
	}
	for _, id := range want {
		if _, ok := manifest.Scenario(id); !ok {
			t.Errorf("hard scenario %q is missing", id)
		}
	}
}

func TestManifestRejectsUnknownEdgesAndRules(t *testing.T) {
	manifest, err := LoadManifest()
	if err != nil {
		t.Fatal(err)
	}
	manifest.Matrices[0].Legal = append(manifest.Matrices[0].Legal, [2]string{"open", "not-a-state"})
	if err := manifest.Validate(); err == nil {
		t.Fatal("unknown transition target was accepted")
	}
	manifest, err = LoadManifest()
	if err != nil {
		t.Fatal(err)
	}
	manifest.Scenarios[0].Rules = []string{"unknown-rule"}
	if err := manifest.Validate(); err == nil {
		t.Fatal("unknown trace rule was accepted")
	}
}

func ExampleSupportedRules() {
	rules := SupportedRules()
	fmt.Println(len(rules) > 0)
	// Output: true
}
