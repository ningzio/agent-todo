package harness

import (
	"encoding/json"
	"strings"
	"testing"
	"time"
)

func TestDifferenceTokenUsagePreservesMissingCounters(t *testing.T) {
	start := &TokenUsageTotals{InputTokens: count(3), OutputTokens: count(5), TotalTokens: count(8)}
	end := &TokenUsageTotals{InputTokens: count(13), TotalTokens: count(20)}

	usage, err := DifferenceTokenUsage(start, end)
	if err != nil {
		t.Fatalf("DifferenceTokenUsage() error = %v", err)
	}
	if usage.UsageComplete {
		t.Fatal("UsageComplete = true with missing cumulative counters")
	}
	if usage.InputTokens == nil || *usage.InputTokens != 10 {
		t.Fatalf("input delta = %v, want 10", usage.InputTokens)
	}
	if usage.OutputTokens != nil {
		t.Fatalf("missing output counter became a value: %d", *usage.OutputTokens)
	}
	if usage.CachedInputTokens != nil || usage.ReasoningTokens != nil {
		t.Fatal("missing cumulative counters must remain nil")
	}
	if usage.TotalTokens == nil || *usage.TotalTokens != 12 {
		t.Fatalf("total delta = %v, want 12", usage.TotalTokens)
	}
	if usage.TurnStartTotal == start || usage.TurnEndTotal == end {
		t.Fatal("cumulative snapshots must be copied")
	}

	encoded, err := json.Marshal(usage)
	if err != nil {
		t.Fatalf("Marshal() error = %v", err)
	}
	jsonText := string(encoded)
	if !strings.Contains(jsonText, `"usage_complete":false`) {
		t.Fatalf("serialized usage does not explicitly mark incomplete: %s", jsonText)
	}
	if strings.Contains(jsonText, `"output_tokens":0`) {
		t.Fatalf("missing output counter was serialized as zero: %s", jsonText)
	}
}

func TestDifferenceTokenUsageCompleteAndRejectsCounterRegression(t *testing.T) {
	start := &TokenUsageTotals{
		InputTokens: count(2), OutputTokens: count(3), CachedInputTokens: count(1),
		ReasoningTokens: count(4), TotalTokens: count(9),
	}
	end := &TokenUsageTotals{
		InputTokens: count(12), OutputTokens: count(13), CachedInputTokens: count(6),
		ReasoningTokens: count(10), TotalTokens: count(35),
	}
	usage, err := DifferenceTokenUsage(start, end)
	if err != nil {
		t.Fatalf("DifferenceTokenUsage() error = %v", err)
	}
	if !usage.UsageComplete {
		t.Fatal("UsageComplete = false with complete cumulative counters")
	}
	if *usage.InputTokens != 10 || *usage.OutputTokens != 10 || *usage.CachedInputTokens != 5 || *usage.ReasoningTokens != 6 || *usage.TotalTokens != 26 {
		t.Fatalf("unexpected token deltas: %+v", usage)
	}

	regressed := &TokenUsageTotals{InputTokens: count(1)}
	if _, err := DifferenceTokenUsage(&TokenUsageTotals{InputTokens: count(2)}, regressed); err == nil {
		t.Fatal("expected a decreasing cumulative counter to fail")
	}
}

func TestTurnEndEventRequiresExplicitUsage(t *testing.T) {
	event := Event{
		SessionID:  "session-1",
		TurnID:     "turn-1",
		Type:       EventTurnCompleted,
		OccurredAt: time.Now().UTC(),
	}
	if err := event.Validate(); err == nil {
		t.Fatal("turn.completed without usage must fail validation")
	}
	event.Usage = UnknownTokenUsage()
	if err := event.Validate(); err != nil {
		t.Fatalf("turn.completed with explicit incomplete usage: %v", err)
	}
}

func TestSessionCapabilitiesExposeSteerAndApprovalKinds(t *testing.T) {
	codexLike := SessionCapabilities{
		NativeSteer:   true,
		ApprovalKinds: []ApprovalKind{ApprovalCommandExecution, ApprovalFileChange, ApprovalMCPElicitation},
	}
	acpLike := SessionCapabilities{
		QueueNextTurnSteer:   true,
		InterruptAndReprompt: true,
		ApprovalKinds:        []ApprovalKind{ApprovalACP},
	}
	if !codexLike.NativeSteer || codexLike.InterruptAndReprompt || codexLike.QueueNextTurnSteer {
		t.Fatalf("native steer capability is ambiguous: %+v", codexLike)
	}
	if acpLike.NativeSteer || !acpLike.InterruptAndReprompt || !acpLike.QueueNextTurnSteer {
		t.Fatalf("ACP fallback capabilities are ambiguous: %+v", acpLike)
	}
	if !codexLike.SupportsApproval(ApprovalMCPElicitation) || acpLike.SupportsApproval(ApprovalCommandExecution) {
		t.Fatal("approval kinds were not exposed accurately")
	}
}

func count(value uint64) *uint64 { return &value }
