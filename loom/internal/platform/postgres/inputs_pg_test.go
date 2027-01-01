//go:build pg

package postgres

import (
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/ningzio/agent-todo/loom/internal/adapters/gitlocal"
	"github.com/ningzio/agent-todo/loom/model"
)

func TestInput(t *testing.T) {
	for _, mode := range []string{"checkout", "stale", "feedback", "retries"} {
		t.Run(mode, func(t *testing.T) {
			f := scenario(t)
			a, c, s := f.req.Actor, f.ctx, f.first
			dir := t.TempDir()
			gitRun(t, dir, "init", "-q", "-b", "fixture")
			old := gitCommit(t, dir, "x", "old")
			next := gitCommit(t, dir, "x", "next")
			f.exec("UPDATE task_defs SET brief=jsonb_build_object('history',$2::text) WHERE owner_id=$1", a.OwnerID, old)
			if mode == "checkout" {
				f.exec("INSERT INTO task_policies VALUES($1,$2,$3,$4,$5,'verified-tree')", a.OwnerID, a.TaskID, scopesJSON(t, a.OuterScopes), dir, next)
			}
			f.claim(true)
			switch mode {
			case "checkout":
				var current, history, digest string
				mustPG(t, f.db.QueryRow(`SELECT payload#>>'{source,code,commit}',payload#>>'{source,brief,history}',payload#>>'{source,code,evidence}' FROM inputs WHERE owner_id=$1`, a.OwnerID).Scan(&current, &history, &digest))
				if current != next || history != old || digest != "verified-tree" {
					t.Fatal(current, history, digest)
				}
				calls := 0
				run := func() error { calls++; return nil }
				mustPG(t, gitlocal.AcceptAt(c, dir, current, run))
				gitRun(t, dir, "switch", "--detach", old)
				if gitlocal.AcceptAt(c, dir, current, run) == nil || calls != 1 {
					t.Fatal(calls)
				}
				res, e := s.SubmitResult(c, a, f.req.LeaseID, f.result, "mismatch", json.RawMessage("{}"))
				f.reject("checkout mismatch", e, model.ErrorStaleInput, res)
				gitRun(t, dir, "switch", "--detach", next)
				_, e = s.SubmitResult(c, a, f.req.LeaseID, f.result, "matching", json.RawMessage("{}"))
				mustPG(t, e)
			case "stale":
				f.exec("INSERT INTO input_bindings(owner_id,task_id,generation,edge_id,binding_status) VALUES($1,$2,1,$3,'invalidated')", a.OwnerID, a.TaskID, fixtureID(t))
				res, e := s.SubmitResult(c, a, f.req.LeaseID, f.result, "submit", json.RawMessage("{}"))
				f.reject("input changed", e, model.ErrorStaleInput, res)
			case "feedback":
				_, e := s.SubmitResult(c, a, f.req.LeaseID, f.result, "submit", json.RawMessage("{}"))
				mustPG(t, e)
				mustPG(t, s.Rework(c, a, f.result, 1, "keep "+old, "use "+next))
				var workflowStatus string
				mustPG(t, f.db.QueryRowContext(c, `SELECT status FROM workflows WHERE owner_id=$1 AND workflow_id=$2`, a.OwnerID, a.WorkflowID).Scan(&workflowStatus))
				if workflowStatus != "running" {
					t.Fatalf("reworked Workflow status = %q", workflowStatus)
				}
				f.exec("UPDATE tasks SET status='ready' WHERE owner_id=$1", a.OwnerID)
				r := f.offer(a.TaskID, "one")
				_, e = s.Claim(c, r)
				mustPG(t, e)
				if f.number("SELECT count(DISTINCT digest) FROM inputs WHERE owner_id=$1", a.OwnerID) != 2 || f.number("SELECT count(*) FROM inputs WHERE owner_id=$1 AND payload#>>'{source,feedback,reason}'=$2", a.OwnerID, "keep "+old) != 1 {
					t.Fatal("feedback")
				}
			case "retries":
				_, e := s.Checkpoint(c, a, f.req.LeaseID, 1, json.RawMessage(`{"saved":"verified"}`))
				mustPG(t, e)
				for i := range 3 {
					if i > 0 {
						f.req = f.offer(a.TaskID, "one")
						f.claim(true)
						raw, e := f.second.Checkpoint(c, a, f.req.LeaseID, 0, nil)
						mustPG(t, e)
						if !strings.Contains(string(raw), "verified") {
							t.Fatal(string(raw))
						}
					}
					_, e = s.RenewLease(c, a, f.req.LeaseID, string(f.req.LeaseID), time.Minute)
					mustPG(t, e)
					if f.number("SELECT count(*) FROM leases WHERE owner_id=$1 AND progress_at IS NOT NULL", a.OwnerID) != 0 {
						t.Fatal("heartbeat advanced progress")
					}
					f.exec("UPDATE leases SET expires_at=now() WHERE owner_id=$1", a.OwnerID)
					mustPG(t, s.Interrupt(c, a, f.req.LeaseID, false))
					mustPG(t, s.ConfirmStop(c, f.alloc(), f.proof("stop", f.alloc())))
				}
				if _, e = s.Offer(c, f.scheduler(a), a, time.Minute); e == nil || f.number("SELECT count(*) FROM results WHERE owner_id=$1 AND status='failed'", a.OwnerID) != 1 || f.number("SELECT count(*) FROM inputs WHERE owner_id=$1", a.OwnerID) != 1 {
					t.Fatal("retry cap")
				}
			}
		})
	}
}

func scopesJSON(t *testing.T, scopes []string) []byte {
	b, e := json.Marshal(scopes)
	mustPG(t, e)
	return b
}
