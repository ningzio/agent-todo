package contract

import (
	"encoding/json"
	"fmt"
	"math/rand"
	"reflect"
	"testing"
)

const deterministicPropertySeedCount = 1024

func generatedInvariantTraces(seed uint64) map[string][]TraceEvent {
	random := rand.New(rand.NewSource(int64(seed)))
	leaseEvents := make([]TraceEvent, 0, 64)
	type activeLease struct{ task, id string }
	activeByResource := make(map[string]activeLease)
	activeByTask := make(map[string]string)
	for index := 0; index < 64; index++ {
		resource := fmt.Sprintf("resource-%d", random.Intn(5))
		task := fmt.Sprintf("task-%d", random.Intn(5))
		if random.Intn(4) == 0 {
			current := activeByResource[resource]
			leaseEvents = append(leaseEvents, TraceEvent{Kind: "lease_released", ResourceID: resource, TaskID: current.task, LeaseID: current.id})
			delete(activeByResource, resource)
			delete(activeByTask, current.task)
			continue
		}
		current := activeByResource[resource]
		lease := current.id
		outcome := OutcomeAccepted
		if current.id != "" {
			if current.task != task {
				lease = ""
				outcome = OutcomeDenied
			}
		} else if activeByTask[task] != "" {
			outcome = OutcomeDenied
		} else {
			lease = fmt.Sprintf("lease-%d-%d", seed, index)
			activeByResource[resource] = activeLease{task: task, id: lease}
			activeByTask[task] = lease
		}
		leaseEvents = append(leaseEvents, TraceEvent{Kind: "claim", ResourceID: resource, TaskID: task, LeaseID: lease, Outcome: outcome})
	}
	if len(activeByResource) == 0 {
		leaseEvents = append(leaseEvents, TraceEvent{Kind: "claim", ResourceID: "resource-final", TaskID: "task-final", LeaseID: "lease-final", Outcome: OutcomeAccepted})
	}

	credential := fmt.Sprintf("credential-%d", random.Intn(4))
	revocationEvents := []TraceEvent{{Kind: "credential_revoked", CredentialID: credential}}
	for index := 0; index < 8; index++ {
		kind := []string{"claim", "submit", "operation"}[random.Intn(3)]
		revocationEvents = append(revocationEvents, TraceEvent{Kind: kind, CredentialID: credential, Outcome: OutcomeDenied})
	}

	sequenceEvents := make([]TraceEvent, 0, 30)
	next := map[string]uint64{"owner-a": uint64(random.Intn(100) + 1), "owner-b": uint64(random.Intn(100) + 1)}
	for index := 0; index < 30; index++ {
		stream := []string{"owner-a", "owner-b"}[random.Intn(2)]
		sequenceEvents = append(sequenceEvents, TraceEvent{Kind: "event", Stream: stream, Seq: next[stream]})
		next[stream]++
	}

	key := fmt.Sprintf("key-%d", random.Intn(8))
	digest := fmt.Sprintf("sha-%d", random.Intn(8))
	receiptEvents := []TraceEvent{
		{Kind: "receipt", OwnerID: "owner", ProjectID: "project", CredentialID: credential, GrantBinding: "grant-1", InstanceID: "instance-1", Operation: "submit", OperationScope: "task", TaskID: "task", IdempotencyKey: key, RequestSHA256: digest, ReceiptID: "receipt-1", Outcome: OutcomeAccepted},
		{Kind: "receipt", OwnerID: "owner", ProjectID: "project", CredentialID: credential, GrantBinding: "grant-1", InstanceID: "instance-1", Operation: "submit", OperationScope: "task", TaskID: "task", IdempotencyKey: key, RequestSHA256: digest, ReceiptID: "receipt-1", Outcome: OutcomeAccepted},
		{Kind: "receipt", OwnerID: "owner", ProjectID: "project", CredentialID: credential, GrantBinding: "grant-1", InstanceID: "instance-1", Operation: "submit", OperationScope: "task", TaskID: "task", IdempotencyKey: key, RequestSHA256: "different-" + digest, Outcome: OutcomeConflict},
	}

	currentGeneration := int64(random.Intn(1000) + 1)
	pointerEvents := []TraceEvent{
		{Kind: "task_pointer", Generation: currentGeneration, CurrentGeneration: currentGeneration, Outcome: OutcomeAccepted},
		{Kind: "task_pointer", Generation: currentGeneration - 1, CurrentGeneration: currentGeneration, Outcome: OutcomeDenied},
	}
	return map[string][]TraceEvent{
		"lease_unique":                  leaseEvents,
		"revocation_replay_denied":      revocationEvents,
		"sequence_strict":               sequenceEvents,
		"receipt_scope":                 receiptEvents,
		"pointer_generation_consistent": pointerEvents,
	}
}

func assertGeneratedProperties(seed uint64) error {
	traces := generatedInvariantTraces(seed)
	for _, rule := range []string{
		"lease_unique",
		"revocation_replay_denied",
		"sequence_strict",
		"receipt_scope",
		"pointer_generation_consistent",
	} {
		events := traces[rule]
		if violations := checkRule(rule, events); len(violations) != 0 {
			counterexample, _ := json.Marshal(ShrinkCounterexample(rule, events))
			return fmt.Errorf("seed=%d property=%s violations=%v shrunk_trace=%s", seed, rule, violations, counterexample)
		}
	}
	return nil
}

func TestDeterministicCoreInvariantSeeds(t *testing.T) {
	for index := uint64(0); index < deterministicPropertySeedCount; index++ {
		seed := 840000 + index
		if err := assertGeneratedProperties(seed); err != nil {
			t.Fatal(err)
		}
	}
}

func FuzzCoreInvariantTraces(f *testing.F) {
	for seed := uint64(1); seed <= 32; seed++ {
		f.Add(seed)
	}
	f.Fuzz(func(t *testing.T, seed uint64) {
		if err := assertGeneratedProperties(seed); err != nil {
			t.Fatal(err)
		}
	})
}

func TestShrinkTracePreservesAndMinimizesCounterexample(t *testing.T) {
	trace := []TraceEvent{{Kind: "claim", ResourceID: "slot-1", TaskID: "task-1", LeaseID: "lease-a", Outcome: OutcomeAccepted}}
	for index := 0; index < 20; index++ {
		trace = append(trace, TraceEvent{Kind: "operation", TaskID: fmt.Sprintf("unrelated-%d", index), Outcome: OutcomeDenied})
	}
	trace = append(trace, TraceEvent{Kind: "claim", ResourceID: "slot-1", TaskID: "task-1", LeaseID: "lease-b", Outcome: OutcomeAccepted})
	original := append([]TraceEvent(nil), trace...)
	shrunk := ShrinkTrace(trace, func(candidate []TraceEvent) bool { return len(checkLeaseUnique(candidate)) != 0 })
	if len(shrunk) != 2 {
		t.Fatalf("shrunk counterexample has %d events, want 2", len(shrunk))
	}
	if len(checkLeaseUnique(shrunk)) == 0 {
		t.Fatal("shrinker removed the counterexample")
	}
	if !reflect.DeepEqual(trace, original) {
		t.Fatal("shrinker mutated its input trace")
	}
}

func TestShrinkCounterexampleKeepsTheOriginalRuleViolation(t *testing.T) {
	trace := []TraceEvent{
		{Kind: "claim", ResourceID: "slot-1", TaskID: "task-1", LeaseID: "lease-a", Outcome: OutcomeAccepted},
		{Kind: "operation", TaskID: "unrelated", Outcome: OutcomeDenied},
		{Kind: "claim", ResourceID: "slot-1", TaskID: "task-1", LeaseID: "lease-b", Outcome: OutcomeAccepted},
	}
	originalViolation := checkLeaseUnique(trace)[0]
	shrunk := ShrinkCounterexample("lease_unique", trace)
	if len(shrunk) != 2 {
		t.Fatalf("shrunk counterexample has %d events, want 2", len(shrunk))
	}
	found := false
	for _, violation := range checkLeaseUnique(shrunk) {
		found = found || violation == originalViolation
	}
	if !found {
		t.Fatalf("shrinker changed the original violation %q to %v", originalViolation, checkLeaseUnique(shrunk))
	}
}

func TestSamePropertySeedProducesSameTrace(t *testing.T) {
	first, err := json.Marshal(generatedInvariantTraces(840840))
	if err != nil {
		t.Fatal(err)
	}
	second, err := json.Marshal(generatedInvariantTraces(840840))
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(first, second) {
		t.Fatal("same property seed produced a different trace")
	}
}
