package postgres

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"github.com/ningzio/agent-todo/loom/model"
)

func TestJournalRestartAndCoverage(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "external")
	journal, err := CreateJournal(dir)
	if err != nil {
		t.Fatal(err)
	}
	owner, err := model.NewID()
	if err != nil {
		t.Fatal(err)
	}
	item := AuditEntry{Owner: owner, Epoch: "before", Kind: "permit", SemanticID: "single", Facts: json.RawMessage(`{"scope":"test"}`)}
	results := make(chan error, 2)
	for range 2 {
		go func(r AuditEntry) { _, _, e := journal.scan(&r); results <- e }(item)
	}
	first, second := <-results, <-results
	if first == nil {
		first, second = second, first
	}
	if code, _ := ErrorCode(first); code != model.ErrorConflict || second != nil {
		t.Fatal(first, second)
	}
	reopened := &AuditJournal{Directory: dir}
	entries, mark, err := reopened.scan(nil)
	if err != nil || len(entries) != 1 || mark.Count != 1 || mark.Digest == "" {
		t.Fatal(mark, err)
	}
	item.Epoch = "after"
	item.Facts = json.RawMessage(`{"scope":"changed"}`)
	if _, _, e := reopened.scan(&item); e == nil {
		t.Fatal("permit reissued after epoch change")
	}
	if _, e := CreateJournal(dir); e == nil {
		t.Fatal("reinitialized journal")
	}
	if err = os.WriteFile(filepath.Join(dir, "00000000000000000002.json"), []byte("{}"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, _, e := reopened.scan(nil); e == nil {
		t.Fatal("unsealed tail")
	}
}
