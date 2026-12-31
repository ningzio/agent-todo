package contract

import (
	"bytes"
	"embed"
	"encoding/json"
	"fmt"
	"io"
	"slices"
	"strings"
)

//go:embed testdata/contract.json
var contractFiles embed.FS

// Manifest is the implementation-independent contract inventory used by the
// transition coverage gate and trace replay tool.
type Manifest struct {
	SchemaVersion                  int            `json:"schema_version"`
	Baseline                       string         `json:"baseline"`
	TransitionCoverageThresholdPct int            `json:"transition_coverage_threshold_percent"`
	TransitionScopeNote            string         `json:"transition_scope_note"`
	Matrices                       []MatrixSpec   `json:"matrices"`
	Scenarios                      []ScenarioSpec `json:"scenarios"`
}

// MatrixSpec contains states and explicitly allowed directed edges. Every
// other registered state pair is an illegal transition in the encoded table.
type MatrixSpec struct {
	ID     string      `json:"id"`
	States []string    `json:"states"`
	Legal  [][2]string `json:"legal"`
}

// ScenarioSpec maps one v4.1 hard scenario to mechanical trace assertions.
type ScenarioSpec struct {
	ID     string   `json:"id"`
	Title  string   `json:"title"`
	Source string   `json:"source"`
	Rules  []string `json:"rules"`
}

// LoadManifest returns the checked-in contract inventory.
func LoadManifest() (Manifest, error) {
	data, err := contractFiles.ReadFile("testdata/contract.json")
	if err != nil {
		return Manifest{}, fmt.Errorf("read contract manifest: %w", err)
	}
	return ParseManifest(data)
}

// ParseManifest validates a manifest before it is used for a verdict.
func ParseManifest(data []byte) (Manifest, error) {
	var manifest Manifest
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&manifest); err != nil {
		return Manifest{}, fmt.Errorf("decode contract manifest: %w", err)
	}
	if err := decoder.Decode(new(any)); err != io.EOF {
		return Manifest{}, fmt.Errorf("contract manifest has trailing data")
	}
	if err := manifest.Validate(); err != nil {
		return Manifest{}, err
	}
	return manifest, nil
}

// Validate rejects ambiguous matrices, scenario IDs, and unsupported rules.
func (manifest Manifest) Validate() error {
	if manifest.SchemaVersion != 1 || strings.TrimSpace(manifest.Baseline) == "" {
		return fmt.Errorf("unsupported or incomplete contract manifest header")
	}
	if manifest.TransitionCoverageThresholdPct < 1 || manifest.TransitionCoverageThresholdPct > 100 {
		return fmt.Errorf("transition coverage threshold must be between 1 and 100")
	}
	if strings.TrimSpace(manifest.TransitionScopeNote) == "" {
		return fmt.Errorf("transition scope note is required")
	}
	seenMatrices := make(map[string]struct{}, len(manifest.Matrices))
	for _, matrix := range manifest.Matrices {
		if matrix.ID == "" || len(matrix.States) == 0 {
			return fmt.Errorf("matrix id and states are required")
		}
		if _, duplicate := seenMatrices[matrix.ID]; duplicate {
			return fmt.Errorf("duplicate matrix id %q", matrix.ID)
		}
		seenMatrices[matrix.ID] = struct{}{}
		states := make(map[string]struct{}, len(matrix.States))
		for _, state := range matrix.States {
			if state == "" {
				return fmt.Errorf("matrix %q has an empty state", matrix.ID)
			}
			if _, duplicate := states[state]; duplicate {
				return fmt.Errorf("matrix %q has duplicate state %q", matrix.ID, state)
			}
			states[state] = struct{}{}
		}
		seenEdges := make(map[[2]string]struct{}, len(matrix.Legal))
		for _, edge := range matrix.Legal {
			if _, ok := states[edge[0]]; !ok {
				return fmt.Errorf("matrix %q edge source %q is unknown", matrix.ID, edge[0])
			}
			if _, ok := states[edge[1]]; !ok {
				return fmt.Errorf("matrix %q edge target %q is unknown", matrix.ID, edge[1])
			}
			if _, duplicate := seenEdges[edge]; duplicate {
				return fmt.Errorf("matrix %q has duplicate edge %q -> %q", matrix.ID, edge[0], edge[1])
			}
			seenEdges[edge] = struct{}{}
		}
	}
	if len(manifest.Matrices) == 0 {
		return fmt.Errorf("contract manifest has no transition matrices")
	}
	seenScenarios := make(map[string]struct{}, len(manifest.Scenarios))
	for _, scenario := range manifest.Scenarios {
		if strings.TrimSpace(scenario.ID) == "" || strings.TrimSpace(scenario.Title) == "" || strings.TrimSpace(scenario.Source) == "" {
			return fmt.Errorf("scenario id, title, and source are required")
		}
		if _, duplicate := seenScenarios[scenario.ID]; duplicate {
			return fmt.Errorf("duplicate scenario id %q", scenario.ID)
		}
		seenScenarios[scenario.ID] = struct{}{}
		if len(scenario.Rules) == 0 {
			return fmt.Errorf("scenario %q has no replay rules", scenario.ID)
		}
		for _, rule := range scenario.Rules {
			if !slices.Contains(supportedRules, rule) {
				return fmt.Errorf("scenario %q uses unsupported rule %q", scenario.ID, rule)
			}
		}
	}
	if len(manifest.Scenarios) != 20 {
		return fmt.Errorf("contract requires 20 hard scenarios, got %d", len(manifest.Scenarios))
	}
	return nil
}

// Scenario returns the scenario by its stable ID.
func (manifest Manifest) Scenario(id string) (ScenarioSpec, bool) {
	for _, scenario := range manifest.Scenarios {
		if scenario.ID == id {
			return scenario, true
		}
	}
	return ScenarioSpec{}, false
}

// Matrix returns the matrix by its stable ID.
func (manifest Manifest) Matrix(id string) (MatrixSpec, bool) {
	for _, matrix := range manifest.Matrices {
		if matrix.ID == id {
			return matrix, true
		}
	}
	return MatrixSpec{}, false
}
