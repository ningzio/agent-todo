// Command loom-contract-replay judges one normalized implementation trace
// against the implementation-independent v4.1 hard-scenario inventory.
package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"os"

	"github.com/ningzio/agent-todo/loom/internal/contract"
)

type verdict struct {
	Scenario   string               `json:"scenario"`
	Passed     bool                 `json:"passed"`
	Violations []contract.Violation `json:"violations,omitempty"`
}

func main() {
	os.Exit(run(os.Args[1:], os.Stdin, os.Stdout, os.Stderr))
}

func run(args []string, input io.Reader, output, diagnostics io.Writer) int {
	flags := flag.NewFlagSet("loom-contract-replay", flag.ContinueOnError)
	flags.SetOutput(diagnostics)
	if err := flags.Parse(args); err != nil {
		return 2
	}
	if flags.NArg() != 1 {
		if _, err := fmt.Fprintln(diagnostics, "usage: loom-contract-replay <scenario-id> < trace.jsonl"); err != nil {
			return 2
		}
		return 2
	}
	scenarioID := flags.Arg(0)
	manifest, err := contract.LoadManifest()
	if err != nil {
		if _, writeErr := fmt.Fprintln(diagnostics, err); writeErr != nil {
			return 2
		}
		return 2
	}
	events, err := contract.DecodeTrace(input)
	if err != nil {
		if _, writeErr := fmt.Fprintln(diagnostics, err); writeErr != nil {
			return 2
		}
		return 2
	}
	violations := contract.Replay(manifest, scenarioID, events)
	result := verdict{Scenario: scenarioID, Passed: len(violations) == 0, Violations: violations}
	encoder := json.NewEncoder(output)
	encoder.SetIndent("", "  ")
	if err := encoder.Encode(result); err != nil {
		if _, writeErr := fmt.Fprintln(diagnostics, err); writeErr != nil {
			return 2
		}
		return 2
	}
	if len(violations) > 0 {
		return 1
	}
	return 0
}
