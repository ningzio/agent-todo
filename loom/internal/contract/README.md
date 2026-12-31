# Contract trace suite

`testdata/contract.json` holds the v4.1 scenario inventory and the transition pairs currently encoded by Loom. Its source note preserves the P0-1 caveat that the complete persisted-state matrix still requires sign-off. The gate checks that each encoded legal and illegal pair is exercised and returns the expected domain result. It does not approve unresolved state semantics.

The twenty scenario IDs and their required trace rules follow T-814 §9. The Go tests include synthetic positive traces and deliberately mutated traces. They verify the replay rules and provide repeatable contract fixtures. A passing synthetic trace is not evidence of a real Dot, Git, Cue, PostgreSQL recovery, or process-isolation run.

Implementation adapters can send normalized observations to the replay command as JSON Lines. Each line is one `TraceEvent` from `trace.go`. Unknown fields are rejected so schema drift cannot silently weaken a verdict.

```sh
go run ./cmd/loom-contract-replay A1 < scenario-a1.jsonl
```

The command prints a JSON verdict. It exits zero when all required rules pass, one when the trace violates a rule, and two when the scenario or input is invalid. Traces should contain only synthetic or authorized evidence and should not include credential material.

`TestDeterministicCoreInvariantSeeds` runs 1,024 fixed seeds over lease, revocation, receipt, event-sequence, and pointer-generation properties. `FuzzCoreInvariantTraces` is a native Go fuzz target. Run it with `go test -run '^$' -fuzz '^FuzzCoreInvariantTraces$' -fuzztime=30s ./internal/contract`. Go stores a discovered failing input under `testdata/fuzz/FuzzCoreInvariantTraces`, where ordinary test runs replay it. `ShrinkTrace` provides delta debugging for normalized event traces.

`RunDeterministicSimulation` interleaves ordered lanes from a stable seed and exposes a virtual service clock with per-actor drift. `StandardFaultFixtures` provides crash-before-commit, crash-after-commit, dropped-response, network-partition, and forward/backward clock-drift inputs. The simulator is a contract reference model. Its result does not replace real PostgreSQL, process, or connector evidence.

The CI transition gate is `scripts/check-contract-coverage.sh`. It requires 100% probes of the current baseline matrix's legal and illegal pairs and checks the unknown-state error path. The manual-only Loom workflow runs this gate and the complete Go test suite. The scope note in `testdata/contract.json` records that this does not sign off the unresolved persisted-state matrix.
