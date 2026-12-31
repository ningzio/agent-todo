//go:build pg

package postgres

import (
	"database/sql"
	"testing"

	"github.com/ningzio/agent-todo/loom/model"
)

func TestSnapshot(t *testing.T) {
	for _, mode := range []string{"control", "repeatable", "revoked", "cancel", "ordered"} {
		t.Run(mode, func(t *testing.T) {
			f := scenario(t)
			a, c, s := f.req.Actor, f.ctx, f.first
			f.claim(true)
			if mode == "ordered" {
				holder, waiter := f.pid(s), f.pid(f.second)
				tx, e := beginA3A4(c, s.db)
				mustPG(t, e)
				defer rollbackA3A4(tx)
				appendOne := func(tx *sql.Tx) error {
					return appendA3A4Event(c, tx, a.OwnerID, a.WorkflowID, a.AgentID, a.RecoveryEpoch, "test", 1, map[string]any{"task_id": a.TaskID}, new([]string))
				}
				mustPG(t, appendOne(tx))
				next := asyncPG(func() (int, error) {
					other, e := beginA3A4(c, f.second.db)
					if e != nil {
						return 0, e
					}
					defer rollbackA3A4(other)
					if e = appendOne(other); e != nil {
						return 0, e
					}
					return 1, other.Commit()
				})
				f.blocked(holder, waiter, "event_counters")
				mustPG(t, tx.Commit())
				mustPG(t, (<-next).err)
				var pos Position
				seen := map[model.ID]bool{}
				for range 4 {
					p, e := s.Snapshot(c, a, pos, 1)
					mustPG(t, e)
					q, e := s.Snapshot(c, a, pos, 1)
					mustPG(t, e)
					if len(p.Events) != 1 || len(q.Events) != 1 || p.Events[0] != q.Events[0] || seen[p.Events[0].ID] || p.Next.Sequence <= pos.Sequence {
						t.Fatal(p, q)
					}
					seen[p.Events[0].ID] = true
					pos = p.Next
				}
				for i := range 3 {
					bad := pos
					switch i {
					case 0:
						bad.Owner = fixtureID(t)
					case 1:
						bad.Epoch = "old"
					case 2:
						bad.Fence++
					}
					if _, e = s.Snapshot(c, a, bad, 1); e == nil {
						t.Fatal("invalid cursor")
					}
				}
				return
			}
			change := func() {
				f.exec(`WITH w AS (UPDATE workflows SET graph_rev=2 WHERE owner_id=$1 RETURNING owner_id) UPDATE tasks SET current_result_id=$2 FROM w WHERE tasks.owner_id=w.owner_id`, a.OwnerID, f.result)
			}
			if mode == "control" {
				tx, e := s.db.BeginTx(c, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
				mustPG(t, e)
				defer rollbackA3A4(tx)
				var rev int
				var id model.ID
				mustPG(t, tx.QueryRowContext(c, "SELECT graph_rev FROM workflows WHERE owner_id=$1", a.OwnerID).Scan(&rev))
				change()
				mustPG(t, tx.QueryRowContext(c, "SELECT current_result_id FROM tasks WHERE owner_id=$1", a.OwnerID).Scan(&id))
				if rev != 1 || id != f.result {
					t.Fatal(rev, id)
				}
				t.Log("mixed", rev, id)
				return
			}
			reached, resume := f.pause("snapshot")
			ch := asyncPG(func() (Page, error) { return s.Snapshot(c, a, Position{}, 10) })
			awaitPause(f, reached, ch)
			switch mode {
			case "revoked":
				_, e := f.revoke("grant")
				mustPG(t, e)
			case "cancel":
				mustPG(t, f.second.Interrupt(c, a, f.req.LeaseID, true))
			default:
				change()
			}
			resume()
			v := <-ch
			if mode != "repeatable" {
				if v.err == nil || len(v.value.Events) != 0 {
					t.Fatal(v)
				}
				return
			}
			mustPG(t, v.err)
			if v.value.View.Revision != 1 || v.value.View.Result != "" {
				t.Fatal(v)
			}
			latest, e := f.second.Snapshot(c, a, Position{}, 10)
			mustPG(t, e)
			if latest.View.Revision != 2 || latest.View.Result != string(f.result) {
				t.Fatal(latest)
			}
			t.Log(v.value.View, latest.View)
		})
	}
}
