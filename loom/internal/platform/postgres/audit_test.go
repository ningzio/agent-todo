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

func TestOpenJournalCreatesThenReopensWithoutResettingState(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "persistent")
	journal, err := OpenJournal(dir)
	if err != nil {
		t.Fatal(err)
	}
	owner, err := model.NewID()
	if err != nil {
		t.Fatal(err)
	}
	entry := AuditEntry{Owner: owner, Epoch: "test", Kind: "credential.revoked", SemanticID: "credential/1", Facts: json.RawMessage(`{"status":"revoked"}`)}
	if _, _, err := journal.scan(&entry); err != nil {
		t.Fatal(err)
	}
	reopened, err := OpenJournal(dir)
	if err != nil {
		t.Fatal(err)
	}
	entries, mark, err := reopened.scan(nil)
	if err != nil || len(entries) != 1 || entries[0].SemanticID != entry.SemanticID || mark.Count != 1 {
		t.Fatalf("reopened journal state = entries %d, mark %+v, err %v", len(entries), mark, err)
	}
}

func TestOpenJournalRejectsExistingUninitializedDirectory(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "incomplete")
	if err := os.Mkdir(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	if _, err := OpenJournal(dir); err == nil {
		t.Fatal("opened and initialized an existing incomplete audit journal")
	}
}
