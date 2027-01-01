//go:build pg

package postgres

import (
	"encoding/json"
	"testing"

	"github.com/ningzio/agent-todo/loom/model"
)

func TestSubmitReplayDoesNotReleaseReplacementSlot(t *testing.T) {
	db := fixturePool(t)
	mustPG(t, ApplyMigrations(t.Context(), db))
	f := newPGCase(t, db, true)
	f.claim(true)

	resultID, err := f.first.SubmitResult(f.ctx, f.req.Actor, f.req.LeaseID, f.result, "submit", json.RawMessage(`{"answer":42}`))
	mustPG(t, err)
	var status string
	if err := f.db.QueryRowContext(f.ctx, `SELECT status FROM physical_slots WHERE owner_id=$1 AND slot_id=$2`, f.req.Actor.OwnerID, f.req.SlotID).Scan(&status); err != nil {
		t.Fatal(err)
	}
	if status != "free" {
		t.Fatalf("successful submit left physical slot %q", status)
	}

	replacementAttempt := fixtureID(t)
	update, err := f.db.ExecContext(f.ctx, `UPDATE physical_slots SET status='occupied',attempt_id=$3,instance_id=$4,instance_generation=$5
WHERE owner_id=$1 AND slot_id=$2`, f.req.Actor.OwnerID, f.req.SlotID, replacementAttempt, f.req.Actor.InstanceID, f.req.Actor.InstanceGeneration)
	mustPG(t, err)
	if count, err := update.RowsAffected(); err != nil || count != 1 {
		t.Fatalf("occupy slot for replacement attempt: rows=%d err=%v", count, err)
	}

	replayedResultID, err := f.first.SubmitResult(f.ctx, f.req.Actor, f.req.LeaseID, f.result, "submit", json.RawMessage(`{"answer":42}`))
	mustPG(t, err)
	if replayedResultID != resultID {
		t.Fatalf("submit replay result = %s, want %s", replayedResultID, resultID)
	}
	var attemptID, instanceID model.ID
	var generation int64
	if err := f.db.QueryRowContext(f.ctx, `SELECT status,attempt_id,instance_id,instance_generation FROM physical_slots
WHERE owner_id=$1 AND slot_id=$2`, f.req.Actor.OwnerID, f.req.SlotID).Scan(&status, &attemptID, &instanceID, &generation); err != nil {
		t.Fatal(err)
	}
	if status != "occupied" || attemptID != replacementAttempt || instanceID != f.req.Actor.InstanceID || generation != f.req.Actor.InstanceGeneration {
		t.Fatalf("submit replay changed replacement slot: status=%q attempt=%s instance=%s generation=%d", status, attemptID, instanceID, generation)
	}
}
