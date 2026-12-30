package graph

// The 8 and 60 ceilings are direct contract limits in v4.1 §4 and P0-1 §2.4.
// Their counting interpretation is a P0-1 §3 recommendation pending measurement.
const (
	SuggestedRoundTaskCountLimit    = 8
	SuggestedWorkflowTaskCountLimit = 60

	SuggestedCountByPersistentTaskID                = true
	SuggestedCountIncludesRootAndHistoricalRounds   = true
	SuggestedRetriesAndReworkDoNotIncreaseTaskCount = true
)
