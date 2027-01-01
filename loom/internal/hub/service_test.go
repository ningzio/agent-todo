package hub

import "testing"

func TestHashPATIsStableAndOneWayShaped(t *testing.T) {
	value := "loom_pat_test_value"
	first := HashPAT(value)
	if first != HashPAT(value) || len(first) != 64 || first == value {
		t.Fatalf("unexpected PAT digest %q", first)
	}
}
