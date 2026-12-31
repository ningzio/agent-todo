package gitlocal

import (
	"strings"
	"testing"

	"github.com/ningzio/agent-todo/loom/model"
)

func TestManifestReportTopology(t *testing.T) {
	base := strings.Repeat("1", 40)
	a := Change{Task: "a", Result: "a1", Version: 1, Input: "input-a", Base: base, Head: strings.Repeat("2", 40)}
	report := DataResult{Task: "report", Result: "r1", Version: 1, Input: "input-report", Requires: []model.ID{a.Result}}
	b := Change{Task: "b", Result: "b1", Version: 1, Input: "input-b", Base: base, Head: strings.Repeat("3", 40), Requires: []model.ID{report.Result}}
	for name, mutate := range map[string]func(*Manifest){
		"transitiveOrder": func(m *Manifest) { m.Items[0], m.Items[1] = b, a },
		"missingReport":   func(m *Manifest) { m.Data = nil },
		"duplicateReport": func(m *Manifest) { m.Data = append(m.Data, report) },
		"reportAsChange":  func(m *Manifest) { m.Items[0].Result = report.Result },
		"missingVersion":  func(m *Manifest) { m.Data[0].Version = 0 },
		"cycle":           func(m *Manifest) { m.Data[0].Requires = []model.ID{report.Result} },
		"missingQCInput": func(m *Manifest) {
			m.Data = append(m.Data, DataResult{Task: "qc", Result: "q1", Version: 1, Input: "qc", Requires: []model.ID{"absent"}})
		},
	} {
		t.Run(name, func(t *testing.T) {
			m := Manifest{Round: "round", Generation: 1, Base: base, Data: []DataResult{report}, Items: []Change{a, b}}
			if err := m.Validate(); err != nil {
				t.Fatal(err)
			}
			mutate(&m)
			if m.Validate() == nil {
				t.Fatal("accepted invalid mixed topology")
			}
		})
	}
}
