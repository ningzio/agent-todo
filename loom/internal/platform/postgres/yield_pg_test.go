//go:build pg

package postgres

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/ningzio/agent-todo/loom/model"
)

func (f *pgCase) offer(task model.ID, slot string) ClaimRequest {
	t := f.t
	r := f.req
	r.Actor.TaskID = task
	r.SlotID = slot
	r.AttemptID, r.LaunchID, r.LeaseID = fixtureID(t), fixtureID(t), fixtureID(t)
	if task != f.req.Actor.TaskID {
		session := f.session
		session.TaskID = task
		_, _, err := f.first.SetTaskSessionPermissions(f.ctx, session)
		mustPG(t, err)
	}
	v, err := f.first.Offer(f.ctx, f.scheduler(r.Actor), r.Actor, time.Minute)
	mustPG(t, err)
	r.DispatchID = v.Dispatch
	return r
}

func (f *pgCase) finish(r ClaimRequest) {
	_, err := f.first.StartAttempt(f.ctx, r.Actor, r.LeaseID, "start-"+string(r.LeaseID))
	mustPG(f.t, err)
	_, err = f.first.SubmitResult(f.ctx, r.Actor, r.LeaseID, fixtureID(f.t), string(r.LeaseID), json.RawMessage(`{"done":true}`))
	mustPG(f.t, err)
	p := f.alloc()
	p.Attempt = r.AttemptID
	p.Slot = r.SlotID
	mustPG(f.t, f.first.ConfirmStop(f.ctx, p, f.proof("stop", p)))
}

func TestYield(t *testing.T) {
	for _, mode := range []string{"single", "parallel"} {
		t.Run(mode, func(t *testing.T) {
			f := scenario(t)
			s, c, a := f.first, f.ctx, f.req.Actor
			f.claim(true)
			x := Expansion{f.req.LeaseID, fixtureID(t), []model.ID{fixtureID(t), fixtureID(t)}, 1}
			bad := x
			bad.Children = []model.ID{x.Children[0], x.Children[0]}
			if s.Expand(c, a, bad) == nil || f.number("SELECT count(*) FROM child_rounds WHERE owner_id=$1", a.OwnerID) != 0 {
				t.Fatal("partial expansion")
			}
			mustPG(t, s.Expand(c, a, x))
			mustPG(t, f.second.Expand(c, a, x))
			if s.ReadyParent(c, a, x.Round) == nil {
				t.Fatal("premature resume")
			}
			r := f.offer(x.Children[0], "one")
			if _, err := s.Claim(c, r); err == nil {
				t.Fatal("missing stop")
			}
			mustPG(t, s.ConfirmStop(c, f.alloc(), f.proof("stop", f.alloc())))
			_, err := s.Claim(c, r)
			mustPG(t, err)
			slot := "one"
			if mode == "single" {
				f.finish(r)
			} else {
				slot = "two"
				f.exec("INSERT INTO physical_slots(owner_id,resource_domain,slot_id,status) VALUES($1,$1::uuid::text,'two','free')", a.OwnerID)
			}
			b := f.offer(x.Children[1], slot)
			_, err = s.Claim(c, b)
			mustPG(t, err)
			if mode == "parallel" {
				if f.number("SELECT count(*) FROM physical_slots WHERE owner_id=$1 AND status='occupied'", a.OwnerID) != 2 {
					t.Fatal("capacity")
				}
				f.finish(r)
			}
			f.finish(b)
			mustPG(t, s.ReadyParent(c, a, x.Round))
			if f.second.ReadyParent(c, a, x.Round) == nil {
				t.Fatal("duplicate ready")
			}
			resume := f.offer(a.TaskID, "one")
			lease, err := s.Claim(c, resume)
			mustPG(t, err)
			again, err := f.second.Claim(c, resume)
			mustPG(t, err)
			if lease.Fence != 2 || !again.Replayed {
				t.Fatal(lease, again)
			}
			f.finish(resume)
			for q, n := range map[string]int{"SELECT count(*) FROM inputs WHERE owner_id=$1": 3, "SELECT count(*) FROM parent_yields WHERE owner_id=$1 AND status='consumed'": 1, "SELECT count(*) FROM results WHERE owner_id=$1": 3, "SELECT count(*) FROM attempts WHERE owner_id=$1": 4} {
				if f.number(q, a.OwnerID) != n {
					t.Fatal(q)
				}
			}
		})
	}
}
