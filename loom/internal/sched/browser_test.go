package sched

import (
	"fmt"
	"testing"

	"github.com/ningzio/agent-todo/loom/model"
)

func TestBrowser(t *testing.T) {
	caps := map[string]any{"browser.viewport.fixed": true, "browser.theme": true}
	for _, size := range [][2]int{{390, 844}, {1440, 900}} {
		for _, theme := range []string{"light", "dark"} {
			t.Run(fmt.Sprintf("%dx%d-%s", size[0], size[1], theme), func(t *testing.T) {
				r := BrowserRequest{size[0], size[1], theme, false}
				if why := CheckBrowser(r, caps); why != "" {
					t.Fatal(why)
				}
			})
		}
	}
	for _, tc := range []struct {
		v      any
		reason model.CandidateReason
	}{{nil, model.CandidateReasonUnknownCapability}, {nil, model.CandidateReasonMissingValue}, {"true", model.CandidateReasonTypeMismatch}, {false, model.CandidateReasonPredicateFailed}} {
		t.Run(string(tc.reason), func(t *testing.T) {
			if tc.reason != model.CandidateReasonUnknownCapability {
				caps["browser.network-count"] = tc.v
			}
			calls := 0
			why := CheckBrowser(BrowserRequest{390, 844, "dark", true}, caps)
			if why == "" {
				calls++
			}
			if why != tc.reason || calls != 0 {
				t.Fatal(why, calls)
			}
		})
	}
}
