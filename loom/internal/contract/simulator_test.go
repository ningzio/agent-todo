package contract

import (
	"encoding/json"
	"fmt"
	"math/rand"
	"reflect"
	"testing"
	"time"
)

const deterministicSimulationSeedCount = 1024

func generatedSimulationLanes(seed uint64) []SimulationLane {
	random := rand.New(rand.NewSource(int64(seed)))
	resource := fmt.Sprintf("slot-%d", random.Intn(4))
	lanes := make([]SimulationLane, 0, 5)
	for index := 0; index < 3; index++ {
		credential := fmt.Sprintf("credential-lease-%d", index)
		task := fmt.Sprintf("task-%d", index)
		key := fmt.Sprintf("claim-key-%d", index)
		claim := SimulationCommand{
			Kind: "claim", Actor: fmt.Sprintf("agent-%d", index), ResourceID: resource,
			TaskID: task, AttemptID: fmt.Sprintf("attempt-%d", index),
			CredentialID: credential, IdempotencyKey: key,
		}
		retry := claim
		start := SimulationCommand{
			Kind: "start", ResourceID: resource, TaskID: task, AttemptID: claim.AttemptID,
			LeaseID: fmt.Sprintf("lease-%d-1", seed),
		}
		lanes = append(lanes, SimulationLane{Name: fmt.Sprintf("lease-%d", index), Commands: []SimulationCommand{claim, retry, start}})
	}
	lanes = append(lanes,
		SimulationLane{Name: "revocation", Commands: []SimulationCommand{
			{Kind: "credential_revoked", CredentialID: "credential-revoked"},
			{Kind: "operation", CredentialID: "credential-revoked", Operation: "submit"},
			{Kind: "claim", CredentialID: "credential-revoked", ResourceID: "revoked-slot", TaskID: "revoked-task", IdempotencyKey: "revoked-key"},
		}},
		SimulationLane{Name: "receipts", Commands: []SimulationCommand{
			{Kind: "receipt", OwnerID: "owner", ProjectID: "project", CredentialID: "credential-receipt", GrantBinding: "grant-1", InstanceID: "instance-1", Operation: "submit", OperationScope: "task", TaskID: "task-receipt", IdempotencyKey: "same-key", RequestSHA256: fmt.Sprintf("sha-%d", random.Intn(8))},
			{Kind: "receipt", OwnerID: "owner", ProjectID: "project", CredentialID: "credential-receipt", GrantBinding: "grant-1", InstanceID: "instance-1", Operation: "submit", OperationScope: "task", TaskID: "task-receipt", IdempotencyKey: "same-key", RequestSHA256: "placeholder"},
			{Kind: "receipt", OwnerID: "owner", ProjectID: "project", CredentialID: "credential-receipt", GrantBinding: "grant-1", InstanceID: "instance-1", Operation: "submit", OperationScope: "task", TaskID: "task-receipt", IdempotencyKey: "same-key", RequestSHA256: "different-digest"},
		}},
		SimulationLane{Name: "events", Commands: []SimulationCommand{
			{Kind: "event", Stream: "owner-a"},
			{Kind: "event", Stream: "owner-b"},
			{Kind: "event", Stream: "owner-a"},
			{Kind: "event", Stream: "owner-b"},
			{Kind: "event", Stream: "owner-a"},
		}},
		SimulationLane{Name: "pointers", Commands: []SimulationCommand{
			{Kind: "task_pointer", Generation: 4, CurrentGen: 4},
			{Kind: "result_pointer", Generation: 3, CurrentGen: 4},
		}},
	)
	lanes[4].Commands[1].RequestSHA256 = lanes[4].Commands[0].RequestSHA256
	return lanes
}

func assertSimulationProperties(seed uint64) error {
	run := RunDeterministicSimulation(seed, generatedSimulationLanes(seed))
	for _, rule := range []string{"lease_unique", "start_claim_order", "revocation_replay_denied", "receipt_scope", "sequence_strict", "pointer_generation_consistent"} {
		if violations := checkRule(rule, run.Trace); len(violations) != 0 {
			counterexample, _ := json.Marshal(ShrinkCounterexample(rule, run.Trace))
			return fmt.Errorf("seed=%d property=%s violations=%v interleaving=%v shrunk_trace=%s", seed, rule, violations, run.Interleaving, counterexample)
		}
	}
	return nil
}

func TestDeterministicConcurrentSimulationSeeds(t *testing.T) {
	for index := uint64(0); index < deterministicSimulationSeedCount; index++ {
		seed := 840000 + index
		if err := assertSimulationProperties(seed); err != nil {
			t.Fatal(err)
		}
	}
}

func FuzzDeterministicConcurrentSimulation(f *testing.F) {
	for seed := uint64(1); seed <= 32; seed++ {
		f.Add(seed)
	}
	f.Fuzz(func(t *testing.T, seed uint64) {
		if err := assertSimulationProperties(seed); err != nil {
			t.Fatal(err)
		}
	})
}

func TestSameSimulationSeedReproducesScheduleAndTrace(t *testing.T) {
	first := RunDeterministicSimulation(840840, generatedSimulationLanes(840840))
	second := RunDeterministicSimulation(840840, generatedSimulationLanes(840840))
	if !reflect.DeepEqual(first, second) {
		t.Fatal("same simulation seed produced different interleaving or observations")
	}
}

func TestStandardFaultFixturesCoverRequiredFailures(t *testing.T) {
	want := map[FaultKind]bool{
		FaultCrashBeforeCommit: false,
		FaultCrashAfterCommit:  false,
		FaultDropResponse:      false,
		FaultNetworkPartition:  false,
		FaultClockDrift:        false,
	}
	for _, fixture := range StandardFaultFixtures() {
		if fixture.Name == "" {
			t.Fatal("fault fixture has no stable name")
		}
		if _, ok := want[fixture.Kind]; ok {
			want[fixture.Kind] = true
		}
	}
	for kind, present := range want {
		if !present {
			t.Errorf("standard fault fixtures omit %q", kind)
		}
	}
}

func TestCrashBeforeCommitAndNetworkPartitionDoNotApplyClaim(t *testing.T) {
	for _, fault := range []FaultKind{FaultCrashBeforeCommit, FaultNetworkPartition} {
		run := RunDeterministicSimulation(8401, []SimulationLane{{Name: "claim", Commands: []SimulationCommand{
			{Kind: "claim", ResourceID: "slot", TaskID: "task", AttemptID: "attempt", CredentialID: "credential", IdempotencyKey: "claim-key", Fault: fault},
			{Kind: "claim", ResourceID: "slot", TaskID: "task", AttemptID: "attempt", CredentialID: "credential", IdempotencyKey: "claim-key"},
		}}})
		if len(run.Observations) != 2 || run.Observations[0].Applied || !run.Observations[1].Applied {
			t.Fatalf("fault %q did not leave the retry as the first committed claim: %+v", fault, run.Observations)
		}
		if run.Observations[0].Outcome != OutcomeBlocked && run.Observations[0].Outcome != OutcomeDenied {
			t.Fatalf("fault %q produced outcome %q", fault, run.Observations[0].Outcome)
		}
	}
}

func TestCrashAfterCommitAndDroppedResponseReplayOneLease(t *testing.T) {
	for _, fault := range []FaultKind{FaultCrashAfterCommit, FaultDropResponse} {
		run := RunDeterministicSimulation(8402, []SimulationLane{{Name: "claim", Commands: []SimulationCommand{
			{Kind: "claim", ResourceID: "slot", TaskID: "task", AttemptID: "attempt", CredentialID: "credential", IdempotencyKey: "claim-key", Fault: fault},
			{Kind: "claim", ResourceID: "slot", TaskID: "task", AttemptID: "attempt", CredentialID: "credential", IdempotencyKey: "claim-key"},
		}}})
		if len(run.Observations) != 2 || !run.Observations[0].Applied || !run.Observations[0].ResponseLost {
			t.Fatalf("fault %q did not commit before losing the response: %+v", fault, run.Observations)
		}
		if run.Observations[0].LeaseID == "" || run.Observations[0].LeaseID != run.Observations[1].LeaseID {
			t.Fatalf("fault %q replay produced multiple leases: %+v", fault, run.Observations)
		}
	}
}

func TestConcurrentTaskClaimsAcrossResourcesCreateAtMostOneLease(t *testing.T) {
	run := RunDeterministicSimulation(8404, []SimulationLane{
		{Name: "instance-a", Commands: []SimulationCommand{{Kind: "claim", ResourceID: "slot-a", TaskID: "same-task", AttemptID: "attempt-a", CredentialID: "credential-a", IdempotencyKey: "key-a"}}},
		{Name: "instance-b", Commands: []SimulationCommand{{Kind: "claim", ResourceID: "slot-b", TaskID: "same-task", AttemptID: "attempt-b", CredentialID: "credential-b", IdempotencyKey: "key-b"}}},
	})
	accepted := 0
	for _, event := range run.Trace {
		if event.Kind == "claim" && event.Outcome == OutcomeAccepted {
			accepted++
		}
	}
	if accepted != 1 {
		t.Fatalf("same Task was leased %d times across two resources: %+v", accepted, run.Trace)
	}
	if violations := checkRule("lease_unique", run.Trace); len(violations) != 0 {
		t.Fatalf("single winning lease violates uniqueness: %v", violations)
	}
}

func TestClockDriftChangesActorViewButNotServiceTime(t *testing.T) {
	run := RunDeterministicSimulation(8403, []SimulationLane{{Name: "drift", Commands: []SimulationCommand{
		{Kind: "clock_drift", Actor: "agent", Fault: FaultClockDrift, ClockDrift: 5 * time.Minute},
		{Kind: "claim", Actor: "agent", ResourceID: "slot-a", TaskID: "task-a", CredentialID: "credential", IdempotencyKey: "claim-key-a"},
		{Kind: "clock_advance", Actor: "agent", ClockAdvance: time.Minute},
		{Kind: "claim", Actor: "agent", ResourceID: "slot-b", TaskID: "task-b", CredentialID: "credential", IdempotencyKey: "claim-key-b"},
	}}})
	if len(run.Observations) != 4 {
		t.Fatalf("observations = %d, want 4", len(run.Observations))
	}
	drift := run.Observations[0].ActorTimeMS - run.Observations[0].ServiceTimeMS
	if drift != (5 * time.Minute).Milliseconds() {
		t.Fatalf("actor/service clock difference = %d ms, want 5 minutes", drift)
	}
	if !run.Observations[1].Applied || run.Observations[1].ServiceTimeMS != run.Observations[0].ServiceTimeMS {
		t.Fatalf("actor drift changed service time or prevented claim: %+v", run.Observations)
	}
	if !run.Observations[3].Applied || run.Observations[3].ServiceTimeMS-run.Observations[1].ServiceTimeMS != time.Minute.Milliseconds() {
		t.Fatalf("virtual service clock did not advance under direct control: %+v", run.Observations)
	}
}
