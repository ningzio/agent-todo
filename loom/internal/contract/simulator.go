package contract

import (
	"fmt"
	"strings"
	"time"
)

// FaultKind names a deterministic fault at one command boundary.
type FaultKind string

const (
	FaultNone              FaultKind = "none"
	FaultCrashBeforeCommit FaultKind = "crash_before_commit"
	FaultCrashAfterCommit  FaultKind = "crash_after_commit"
	FaultDropResponse      FaultKind = "drop_response"
	FaultNetworkPartition  FaultKind = "network_partition"
	FaultClockDrift        FaultKind = "clock_drift"
)

// FaultFixture is a reusable fault input for deterministic simulations.
type FaultFixture struct {
	Name       string
	Kind       FaultKind
	ClockDrift time.Duration
}

// StandardFaultFixtures returns the supported crash, delivery, partition, and
// clock fixtures without exposing mutable package state.
func StandardFaultFixtures() []FaultFixture {
	return []FaultFixture{
		{Name: "crash-before-commit", Kind: FaultCrashBeforeCommit},
		{Name: "crash-after-commit", Kind: FaultCrashAfterCommit},
		{Name: "drop-response", Kind: FaultDropResponse},
		{Name: "network-partition", Kind: FaultNetworkPartition},
		{Name: "clock-drift-forward", Kind: FaultClockDrift, ClockDrift: 5 * time.Minute},
		{Name: "clock-drift-backward", Kind: FaultClockDrift, ClockDrift: -5 * time.Minute},
	}
}

// VirtualClock advances only when commanded. Actor drift never changes core time.
type VirtualClock struct {
	nowMillis int64
	drift     map[string]int64
}

func newVirtualClock() VirtualClock {
	return VirtualClock{nowMillis: 1_800_000_000_000, drift: make(map[string]int64)}
}

// NowMillis returns canonical service time for core and drifted time for an actor.
func (clock *VirtualClock) NowMillis(actor string) int64 {
	return clock.nowMillis + clock.drift[actor]
}

// Advance moves canonical time while preserving actor offsets.
func (clock *VirtualClock) Advance(duration time.Duration) {
	clock.nowMillis += duration.Milliseconds()
}

// SetDrift applies a deterministic client clock offset.
func (clock *VirtualClock) SetDrift(actor string, drift time.Duration) {
	clock.drift[actor] = drift.Milliseconds()
}

// SimulationCommand is one operation in a deterministic simulation lane.
type SimulationCommand struct {
	Kind           string
	Actor          string
	ResourceID     string
	TaskID         string
	AttemptID      string
	LeaseID        string
	CredentialID   string
	OwnerID        string
	ProjectID      string
	GrantBinding   string
	InstanceID     string
	Operation      string
	OperationScope string
	IdempotencyKey string
	RequestSHA256  string
	Stream         string
	Generation     int64
	CurrentGen     int64
	Fault          FaultKind
	ClockDrift     time.Duration
	ClockAdvance   time.Duration
}

// SimulationLane preserves command order inside one concurrently runnable lane.
type SimulationLane struct {
	Name     string
	Commands []SimulationCommand
}

// SimulationObservation records the modeled commit result and response path.
type SimulationObservation struct {
	Lane          string
	CommandIndex  int
	Kind          string
	Outcome       string
	Applied       bool
	ResponseLost  bool
	LeaseID       string
	ReceiptID     string
	ActorTimeMS   int64
	ServiceTimeMS int64
}

// SimulationRun is a deterministic schedule and its normalized trace.
type SimulationRun struct {
	Seed         uint64
	Interleaving []string
	Trace        []TraceEvent
	Observations []SimulationObservation
}

type simulatedLease struct {
	id             string
	credentialID   string
	taskID         string
	attemptID      string
	idempotencyKey string
}

type simulatedReceipt struct {
	digest string
	id     string
}

// RunDeterministicSimulation serializes the next command from a pseudo-randomly
// selected runnable lane. Its xorshift schedule is stable across Go releases.
func RunDeterministicSimulation(seed uint64, lanes []SimulationLane) SimulationRun {
	run := SimulationRun{Seed: seed}
	clock := newVirtualClock()
	activeLeases := make(map[string]simulatedLease)
	activeTasks := make(map[string]string)
	revoked := make(map[string]bool)
	receipts := make(map[string]simulatedReceipt)
	sequences := make(map[string]uint64)
	positions := make([]int, len(lanes))
	leaseCounter := uint64(0)
	receiptCounter := uint64(0)
	state := seed
	if state == 0 {
		state = 0x9e3779b97f4a7c15
	}

	for {
		runnable := make([]int, 0, len(lanes))
		for index, lane := range lanes {
			if positions[index] < len(lane.Commands) {
				runnable = append(runnable, index)
			}
		}
		if len(runnable) == 0 {
			break
		}
		state = nextScheduleValue(state)
		laneIndex := runnable[int(state%uint64(len(runnable)))]
		lane := lanes[laneIndex]
		commandIndex := positions[laneIndex]
		command := lane.Commands[commandIndex]
		positions[laneIndex]++
		run.Interleaving = append(run.Interleaving, fmt.Sprintf("%s/%d:%s", lane.Name, commandIndex, command.Kind))
		observation := SimulationObservation{
			Lane:          lane.Name,
			CommandIndex:  commandIndex,
			Kind:          command.Kind,
			Outcome:       OutcomeAccepted,
			ActorTimeMS:   clock.NowMillis(command.Actor),
			ServiceTimeMS: clock.NowMillis("core"),
		}
		if command.Fault == FaultClockDrift {
			clock.SetDrift(command.Actor, command.ClockDrift)
			observation.ActorTimeMS = clock.NowMillis(command.Actor)
			observation.ServiceTimeMS = clock.NowMillis("core")
		}
		if command.Kind == "clock_advance" {
			clock.Advance(command.ClockAdvance)
			run.Observations = append(run.Observations, observation)
			continue
		}
		if command.Fault == FaultNetworkPartition {
			observation.Outcome = OutcomeDenied
			appendCommandTrace(&run, command, observation)
			run.Observations = append(run.Observations, observation)
			continue
		}
		if command.Fault == FaultCrashBeforeCommit {
			observation.Outcome = OutcomeBlocked
			appendCommandTrace(&run, command, observation)
			run.Observations = append(run.Observations, observation)
			continue
		}

		switch command.Kind {
		case "claim":
			if command.TaskID == "" || command.ResourceID == "" || revoked[command.CredentialID] {
				observation.Outcome = OutcomeDenied
				break
			}
			if activeID, occupied := activeTasks[command.TaskID]; occupied {
				current := activeLeases[command.ResourceID]
				if current.id != activeID {
					observation.Outcome = OutcomeDenied
					break
				}
			}
			current, occupied := activeLeases[command.ResourceID]
			if occupied {
				if current.credentialID == command.CredentialID && current.taskID == command.TaskID && current.idempotencyKey == command.IdempotencyKey {
					observation.LeaseID = current.id
					observation.Applied = true
				} else {
					observation.Outcome = OutcomeDenied
				}
				break
			}
			leaseCounter++
			leaseID := fmt.Sprintf("lease-%d-%d", seed, leaseCounter)
			activeLeases[command.ResourceID] = simulatedLease{
				id:             leaseID,
				credentialID:   command.CredentialID,
				taskID:         command.TaskID,
				attemptID:      command.AttemptID,
				idempotencyKey: command.IdempotencyKey,
			}
			activeTasks[command.TaskID] = leaseID
			observation.LeaseID = leaseID
			observation.Applied = true
		case "start":
			current, occupied := activeLeases[command.ResourceID]
			if occupied && current.id == command.LeaseID && current.attemptID == command.AttemptID {
				observation.LeaseID = current.id
				observation.Applied = true
			} else {
				observation.Outcome = OutcomeDenied
			}
		case "stop_ack":
			current, occupied := activeLeases[command.ResourceID]
			if occupied && (command.LeaseID == "" || command.LeaseID == current.id) {
				delete(activeLeases, command.ResourceID)
				delete(activeTasks, current.taskID)
				observation.LeaseID = current.id
				observation.Applied = true
			} else {
				observation.Outcome = OutcomeDenied
			}
		case "credential_revoked":
			revoked[command.CredentialID] = true
			observation.Applied = true
		case "operation", "submit":
			if revoked[command.CredentialID] {
				observation.Outcome = OutcomeDenied
			} else {
				observation.Applied = true
			}
		case "receipt":
			key := strings.Join([]string{command.OwnerID, command.ProjectID, command.CredentialID, command.GrantBinding, command.InstanceID, command.Operation, command.OperationScope, command.TaskID, command.IdempotencyKey}, "\x00")
			if current, exists := receipts[key]; exists {
				observation.ReceiptID = current.id
				observation.Applied = true
				if current.digest != command.RequestSHA256 {
					observation.Outcome = OutcomeConflict
				}
			} else {
				receiptCounter++
				id := fmt.Sprintf("receipt-%d-%d", seed, receiptCounter)
				receipts[key] = simulatedReceipt{digest: command.RequestSHA256, id: id}
				observation.ReceiptID = id
				observation.Applied = true
			}
		case "event":
			sequences[command.Stream]++
			observation.Applied = true
		case "task_pointer", "result_pointer":
			if command.Generation <= 0 || command.Generation != command.CurrentGen {
				observation.Outcome = OutcomeDenied
			} else {
				observation.Applied = true
			}
		case "clock_drift":
			observation.Applied = true
		default:
			observation.Outcome = OutcomeDenied
		}

		if command.Kind == "event" {
			run.Trace = append(run.Trace, TraceEvent{Kind: command.Kind, Stream: command.Stream, Seq: sequences[command.Stream], Outcome: observation.Outcome})
		} else {
			appendCommandTrace(&run, command, observation)
		}
		if command.Fault == FaultCrashAfterCommit || command.Fault == FaultDropResponse {
			observation.ResponseLost = observation.Applied || observation.Outcome == OutcomeConflict
		}
		run.Observations = append(run.Observations, observation)
	}
	return run
}

func appendCommandTrace(run *SimulationRun, command SimulationCommand, observation SimulationObservation) {
	event := TraceEvent{
		Kind:              command.Kind,
		Outcome:           observation.Outcome,
		ResourceID:        command.ResourceID,
		TaskID:            command.TaskID,
		AttemptID:         command.AttemptID,
		LeaseID:           observation.LeaseID,
		CredentialID:      command.CredentialID,
		OwnerID:           command.OwnerID,
		ProjectID:         command.ProjectID,
		GrantBinding:      command.GrantBinding,
		InstanceID:        command.InstanceID,
		Operation:         command.Operation,
		OperationScope:    command.OperationScope,
		IdempotencyKey:    command.IdempotencyKey,
		RequestSHA256:     command.RequestSHA256,
		ReceiptID:         observation.ReceiptID,
		Generation:        command.Generation,
		CurrentGeneration: command.CurrentGen,
	}
	run.Trace = append(run.Trace, event)
}

func nextScheduleValue(state uint64) uint64 {
	state ^= state >> 12
	state ^= state << 25
	state ^= state >> 27
	return state * 0x2545f4914f6cdd1d
}
