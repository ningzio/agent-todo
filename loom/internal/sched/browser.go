package sched

import "github.com/ningzio/agent-todo/loom/model"

type BrowserRequest struct {
	Width, Height int
	Theme         string
	NetworkCount  bool
}

// CheckBrowser applies every hard predicate before calling the browser.
func CheckBrowser(r BrowserRequest, capabilities map[string]any) model.CandidateReason {
	if r.Width <= 0 || r.Height <= 0 || r.Theme == "" {
		return model.CandidateReasonMissingValue
	}
	if r.Theme != "light" && r.Theme != "dark" {
		return model.CandidateReasonPredicateFailed
	}
	keys := []string{"browser.viewport.fixed", "browser.theme"}
	if r.NetworkCount {
		keys = append(keys, "browser.network-count")
	}
	for _, key := range keys {
		v, known := capabilities[key]
		if !known {
			return model.CandidateReasonUnknownCapability
		}
		if v == nil {
			return model.CandidateReasonMissingValue
		}
		enabled, ok := v.(bool)
		if !ok {
			return model.CandidateReasonTypeMismatch
		}
		if !enabled {
			return model.CandidateReasonPredicateFailed
		}
	}
	return ""
}
