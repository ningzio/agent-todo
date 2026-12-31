//go:build pg

package postgres

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/ningzio/agent-todo/loom/model"

	"github.com/ningzio/agent-todo/loom/internal/adapters/gitlocal"
)

func TestManifest(t *testing.T) {
	for _, mode := range []string{"replace", "remove", "dependent", "conflict"} {
		t.Run(mode, func(t *testing.T) {
			f := scenario(t)

			c, s, a := f.ctx, f.first, f.req.Actor
			dir := t.TempDir()
			gitRun(t, dir, "init", "-q", "-b", "fixture")
			base := gitCommit(t, dir, "checkpoint", "parent")
			gitCommit(t, dir, "x", "1")
			a1 := gitCommit(t, dir, "rejected", "old")
			gitRun(t, dir, "switch", "--detach", base)
			b1 := gitCommit(t, dir, "y", "ok")
			gitRun(t, dir, "switch", "--detach", base)
			a2 := gitCommit(t, dir, "x", "2")
			gitRun(t, dir, "switch", "--detach", base)
			f.code(dir, base)
			f.claim(true)
			mustPG(t, s.SaveCleanBase(c, f.req, 1))
			xgraph := Expansion{f.req.LeaseID, fixtureID(t), []ChildSpec{f.spec(), f.spec()}, 1}
			if mode == "dependent" {
				xgraph.Children[1].DependsOn = []model.ID{xgraph.Children[0].ID}
			}
			mustPG(t, s.Expand(c, a, xgraph))
			f.stop(f.req)
			_, A := f.publish(xgraph.Children[0].ID, xgraph.Round, dir, base, a1)
			_, B := f.publish(xgraph.Children[1].ID, xgraph.Round, dir, base, b1)
			if mode == "dependent" {
				B.Requires = []model.ID{A.Result}
			}
			m := gitlocal.Manifest{Round: xgraph.Round, Generation: 1, Base: base, Items: []gitlocal.Change{A, B}}
			var acceptance string
			var fence, rev int64
			resume := func() {
				mustPG(t, s.ReadyParent(c, a, m.Round))
				r, lease := f.runChild(a.TaskID)
				f.req = r
				fence = lease.Fence
				rev = lease.Children.Revision
				bad := *lease.Children
				bad.Parent = fixtureID(t)
				if _, e := s.AcceptChildren(c, r, bad); e == nil {
					t.Fatal("other parent")
				}
				if _, e := s.PlanIntegration(c, r, m); e == nil {
					t.Fatal("plan without acceptance")
				}
				var e error
				acceptance, e = s.AcceptChildren(c, r, *lease.Children)
				mustPG(t, e)
				raw, _ := json.Marshal(map[string]string{"acceptance": acceptance})
				if _, e = s.SubmitResult(c, a, r.LeaseID, fixtureID(t), "no-plan", raw); e == nil {
					t.Fatal("write child without plan")
				}
				for i := range 4 {
					bad := m
					bad.Items = append([]gitlocal.Change(nil), m.Items...)
					switch i {
					case 0:
						bad.Round = fixtureID(t)
					case 1:
						bad.Items[0].Task = fixtureID(t)
					case 2:
						bad.Items[0].Result = fixtureID(t)
					case 3:
						bad.Items[0].Version++
					}
					if _, e = s.PlanIntegration(c, r, bad); e == nil {
						t.Fatal("fictional plan", i)
					}
				}
			}
			resume()
			build := func() (string, GitIntent, error) {
				digest, e := s.PlanIntegration(c, f.req, m)
				mustPG(t, e)
				ref := PrivateRef("candidate", a, m.Round, m.Generation, "")
				w := gitlocal.Ref{Repo: dir, Allowed: ref}
				x := GitIntent{fixtureID(t), m.Round, f.req.LeaseID, m.Generation, fence, digest, ref, gitlocal.Absent, base, dir, rev}
				mustPG(t, s.ApplyRef(c, a, x, w))
				tip, err := m.Build(c, dir, func(i int, old, next string) error {
					x.ID, x.Old, x.Next = fixtureID(t), old, next
					if err := s.ApplyRef(c, a, x, w); err != nil {
						return err
					}
					return nil
				})
				return tip, x, err
			}
			old, prior, err := build()
			mustPG(t, err)
			if gitRun(t, dir, "show", old+":rejected") != "old" {
				t.Fatal("fixture")
			}
			oldParent := f.req
			oldA := A
			m.Generation++
			if mode == "remove" {
				mustPG(t, s.SaveCleanBase(c, f.req, 2))
				xgraph = Expansion{f.req.LeaseID, fixtureID(t), []ChildSpec{f.spec()}, rev}
				mustPG(t, s.Expand(c, a, xgraph))
				f.stop(f.req)
				m.Round = xgraph.Round
				_, B = f.publish(xgraph.Children[0].ID, m.Round, dir, base, b1)
				m.Items = []gitlocal.Change{B}
			} else {
				mustPG(t, s.ReworkChild(c, a, ChildTarget{A.Task, m.Round, 1, rev}, A.Result, A.Version, "reject A1", "remove rejected file"))
				if _, e := s.SubmitResult(c, a, oldParent.LeaseID, fixtureID(t), "obsolete", []byte("{}")); e == nil {
					t.Fatal("old parent promoted")
				}
				f.stop(oldParent)
				_, A = f.publish(A.Task, m.Round, dir, base, a2)
				if mode == "dependent" {
					_, B = f.publish(B.Task, m.Round, dir, base, b1)
					B.Requires = []model.ID{A.Result}
					if B.Version != 2 {
						t.Fatal("B was reused")
					}
				} else if mode == "conflict" {

					mustPG(t, s.ReworkChild(c, a, ChildTarget{B.Task, m.Round, 1, rev}, B.Result, B.Version, "conflict fixture", "new B"))
					_, B = f.publish(B.Task, m.Round, dir, base, a1)
				} else {
					B.Reused = true
					B.Revalidation = "independent"
				}
				m.Items = []gitlocal.Change{A, B}
			}
			resume()
			stale := m
			stale.Items = []gitlocal.Change{oldA, B}
			if _, e := s.PlanIntegration(c, f.req, stale); e == nil {
				t.Fatal("accepted A1")
			}
			tip, x, err := build()
			if mode == "conflict" {
				if err == nil || !strings.Contains(err.Error(), "conflict") || f.number("SELECT count(*) FROM integration_steps WHERE owner_id=$1 AND integration_generation=2", a.OwnerID) != 1 {
					t.Fatal(err)
				}
				return
			}
			mustPG(t, err)
			if s.ApplyRef(c, a, prior, gitlocal.Ref{Repo: dir, Allowed: prior.Ref}) == nil {
				t.Fatal("obsolete promotion")
			}
			files := gitRun(t, dir, "ls-tree", "--name-only", tip)
			t.Log(old, tip, files)
			if strings.Contains(files, "rejected") || !strings.Contains(files, "checkpoint") || !strings.Contains(files, "y") || strings.Contains(files, "x") == (mode == "remove") {
				t.Fatal(files)
			}
			x.Ref = PrivateRef("delivery", a, m.Round, m.Generation, "")
			x.ID = fixtureID(t)
			x.Old = gitlocal.Absent
			x.Next = tip
			if s.ApplyRef(c, a, x, gitlocal.Ref{Repo: dir, Allowed: x.Ref}) == nil {
				t.Fatal("untested delivery")
			}
			gitRun(t, dir, "switch", "--detach", tip)
			mustPG(t, s.TestCandidate(c, a, x, "tree-verified"))
			mustPG(t, s.ApplyRef(c, a, x, gitlocal.Ref{Repo: dir, Allowed: x.Ref}))
			for _, suffix := range []string{"", "/second"} {
				other := x
				other.ID = fixtureID(t)
				other.Ref += suffix
				w := &faultRef{Ref: gitlocal.Ref{Repo: dir, Allowed: other.Ref}}
				if s.ApplyRef(c, a, other, w) == nil || w.calls != 0 {
					t.Fatal("second delivery", w.calls)
				}
			}
			if gitRun(t, dir, "rev-parse", x.Ref) != tip {
				t.Fatal("delivery")
			}
			if _, bad := s.SubmitResult(c, a, f.req.LeaseID, f.result, "unverified", json.RawMessage("{}")); bad == nil {
				t.Fatal("unverified result")
			}
			payload, e := json.Marshal(map[string]string{"acceptance": acceptance, "tested": tip, "manifest": x.Manifest, "ref": x.Ref})
			mustPG(t, e)
			_, e = s.SubmitResult(c, a, f.req.LeaseID, f.result, "done", payload)
			mustPG(t, e)
			if f.number("SELECT count(*) FROM results WHERE owner_id=$1 AND payload->>'tested'=$2", a.OwnerID, tip) != 1 {
				t.Fatal("result")
			}
		})
	}
}

func (f *pgCase) stop(r ClaimRequest) {
	p := f.alloc()
	p.Attempt = r.AttemptID
	p.Slot = r.SlotID
	mustPG(f.t, f.first.ConfirmStop(f.ctx, p, f.proof("stop", p)))
}

func (f *pgCase) runChild(id model.ID) (ClaimRequest, ClaimResult) {
	r := f.offer(id, "one")
	lease, e := f.first.Claim(f.ctx, r)
	mustPG(f.t, e)
	_, e = f.first.StartAttempt(f.ctx, r.Actor, r.LeaseID, "start-"+string(r.LeaseID))
	mustPG(f.t, e)
	return r, lease
}

func (f *pgCase) publish(id model.ID, round model.ID, dir, base, head string) (ClaimRequest, gitlocal.Change) {
	r, lease := f.runChild(id)
	a := r.Actor
	var gen, rev int64
	mustPG(f.t, f.db.QueryRow("SELECT generation,graph_rev FROM tasks JOIN workflows USING(owner_id,workflow_id) WHERE owner_id=$1 AND task_id=$2", a.OwnerID, id).Scan(&gen, &rev))
	change := gitlocal.Change{Task: id, Result: fixtureID(f.t), Base: base, Head: head, Input: f.input(id)}
	payload := []byte("{}")
	if head != "" {
		gitRun(f.t, dir, "switch", "--detach", head)
		defer gitRun(f.t, dir, "switch", "--detach", base)
		ref := PrivateRef("child", a, round, gen, r.AttemptID)
		x := GitIntent{fixtureID(f.t), round, r.LeaseID, gen, lease.Fence, change.Input, ref, gitlocal.Absent, head, dir, rev}
		mustPG(f.t, f.first.ApplyRef(f.ctx, a, x, gitlocal.Ref{Repo: dir, Allowed: ref}))
		var e error
		payload, e = json.Marshal(map[string]string{"repository": dir, "base": base, "head": head, "ref": ref})
		mustPG(f.t, e)
	}
	_, e := f.first.SubmitResult(f.ctx, a, r.LeaseID, change.Result, string(r.LeaseID), payload)
	mustPG(f.t, e)
	f.stop(r)
	mustPG(f.t, f.db.QueryRow("SELECT version FROM results WHERE owner_id=$1 AND result_id=$2", a.OwnerID, change.Result).Scan(&change.Version))
	return r, change
}

func TestDependencyReopen(t *testing.T) {
	for _, claimed := range []bool{false, true} {
		f := scenario(t)
		s, c, a := f.first, f.ctx, f.req.Actor
		f.claim(true)
		x := Expansion{f.req.LeaseID, fixtureID(t), []ChildSpec{f.spec(), f.spec()}, 1}
		x.Children[1].DependsOn = []model.ID{x.Children[0].ID}
		if s.Expand(c, a, x) == nil {
			t.Fatal("missing clean checkpoint")
		}
		mustPG(t, s.SaveCleanBase(c, f.req, 1))
		bad := x
		bad.Children = append([]ChildSpec(nil), x.Children...)
		bad.Children[1].Ceiling = []string{"unauthorized"}
		if e := s.Expand(c, a, bad); e == nil {
			t.Fatal("delegation escalation")
		}
		bad.Children[0].DependsOn = []model.ID{x.Children[1].ID}
		bad.Children[1] = x.Children[1]
		if e := s.Expand(c, a, bad); e == nil {
			t.Fatal("cyclic graph")
		}
		if f.number("SELECT count(*) FROM tasks WHERE owner_id=$1", a.OwnerID) != 1 {
			t.Fatal("partial graph")
		}
		mustPG(t, s.Expand(c, a, x))
		f.stop(f.req)
		_, A := f.publish(x.Children[0].ID, x.Round, "", "", "")
		b := f.offer(x.Children[1].ID, "one")
		if claimed {
			_, e := s.Claim(c, b)
			mustPG(t, e)
			_, e = s.StartAttempt(c, b.Actor, b.LeaseID, "b")
			mustPG(t, e)
		}
		if s.ReworkChild(c, a, ChildTarget{A.Task, x.Round, 1, 1}, A.Result, 1, "bad", "redo") == nil {
			t.Fatal("stale graph authorized")
		}
		mustPG(t, s.ReworkChild(c, a, ChildTarget{A.Task, x.Round, 1, 2}, A.Result, 1, "bad", "redo"))
		if f.number("SELECT count(*) FROM tasks WHERE owner_id=$1 AND task_id=$2 AND current_dispatch_id IS NULL AND status='waiting'", a.OwnerID, b.Actor.TaskID) != 1 {
			t.Fatal("B still offered")
		}
		if claimed {
			if _, e := s.SubmitResult(c, b.Actor, b.LeaseID, fixtureID(t), "late", []byte("{}")); e == nil {
				t.Fatal("late result")
			}
			if f.number("SELECT count(*) FROM inputs WHERE owner_id=$1 AND task_id=$2 AND payload#>>'{source,dependencies,0,1}'=$3", a.OwnerID, b.Actor.TaskID, string(A.Result)) != 1 {
				t.Fatal("input changed")
			}
			f.stop(b)
		} else if _, e := s.Claim(c, b); e == nil {
			t.Fatal("stale invitation")
		}
		_, newA := f.publish(A.Task, x.Round, "", "", "")
		_, B := f.publish(b.Actor.TaskID, x.Round, "", "", "")
		if newA.Version != 2 || f.number("SELECT count(*) FROM inputs WHERE owner_id=$1 AND task_id=$2 AND payload#>>'{source,dependencies,0,1}'=$3", a.OwnerID, B.Task, string(newA.Result)) != 1 {
			t.Fatal("B missing new A")
		}
	}
}

func TestMixedManifest(t *testing.T) {
	for _, mode := range []string{"deliver", "reopen"} {
		t.Run(mode, func(t *testing.T) {
			f := scenario(t)
			a, s, c := f.req.Actor, f.first, f.ctx
			dir := t.TempDir()
			gitRun(t, dir, "init", "-q", "-b", "fixture")
			base := gitCommit(t, dir, "base", "parent")
			head := gitCommit(t, dir, "implementation", "tested")
			gitRun(t, dir, "switch", "--detach", base)
			f.code(dir, base)
			f.claim(true)
			mustPG(t, s.SaveCleanBase(c, f.req, 1))
			x := Expansion{f.req.LeaseID, fixtureID(t), []ChildSpec{f.spec(), f.spec(), f.spec()}, 1}
			for _, i := range []int{0, 2} {
				x.Children[i].Ceiling = []string{"task.claim", "task.start", "task.submit"}
			}
			x.Children[1].DependsOn = []model.ID{x.Children[0].ID}
			x.Children[2].DependsOn = []model.ID{x.Children[1].ID}
			mustPG(t, s.Expand(c, a, x))
			f.stop(f.req)
			_, analysis := f.publish(x.Children[0].ID, x.Round, dir, base, "")
			_, code := f.publish(x.Children[1].ID, x.Round, dir, base, head)
			_, qc := f.publish(x.Children[2].ID, x.Round, dir, base, "")
			mustPG(t, s.ReadyParent(c, a, x.Round))
			parent, lease := f.runChild(a.TaskID)
			accepted, e := s.AcceptChildren(c, parent, *lease.Children)
			mustPG(t, e)
			code.Requires = []model.ID{analysis.Result}
			m := gitlocal.Manifest{Round: x.Round, Generation: 1, Base: base, Items: []gitlocal.Change{code}}
			if len(lease.Children.Items) != 3 || qc.Head != "" {
				t.Fatal("incomplete acceptance")
			}
			m.Data = []gitlocal.DataResult{
				{Task: analysis.Task, Result: analysis.Result, Version: analysis.Version, Input: analysis.Input},
				{Task: qc.Task, Result: qc.Result, Version: qc.Version, Input: qc.Input, Requires: []model.ID{code.Result}},
			}
			for _, mutate := range []func(*gitlocal.Manifest){
				func(b *gitlocal.Manifest) { b.Data[0].Version++ },
				func(b *gitlocal.Manifest) { b.Data[0].Input = "invented" },
				func(b *gitlocal.Manifest) { b.Data[1].Requires = nil },
				func(b *gitlocal.Manifest) { b.Items[0].Requires = nil },
				func(b *gitlocal.Manifest) { b.Data = b.Data[1:] },
				func(b *gitlocal.Manifest) { b.Data[0].Requires = []model.ID{code.Result} },
			} {
				bad := m
				bad.Items = append([]gitlocal.Change(nil), m.Items...)
				bad.Data = append([]gitlocal.DataResult(nil), m.Data...)
				mutate(&bad)
				if _, err := s.PlanIntegration(c, parent, bad); err == nil {
					t.Fatal("bad report accepted")
				}
			}
			digest, e := s.PlanIntegration(c, parent, m)
			mustPG(t, e)
			ref := PrivateRef("candidate", a, x.Round, 1, "")
			w := gitlocal.Ref{Repo: dir, Allowed: ref}
			intent := GitIntent{fixtureID(t), x.Round, parent.LeaseID, 1, lease.Fence, digest, ref, gitlocal.Absent, base, dir, lease.Children.Revision}
			mustPG(t, s.ApplyRef(c, a, intent, w))
			tip, e := m.Build(c, dir, func(i int, old, next string) error {
				if i != 0 {
					t.Fatal("report generated Git step")
				}
				intent.ID, intent.Old, intent.Next = fixtureID(t), old, next
				return s.ApplyRef(c, a, intent, w)
			})
			mustPG(t, e)
			gitRun(t, dir, "switch", "--detach", tip)
			if gitRun(t, dir, "show", tip+":implementation") != "tested" {
				t.Fatal("missing change")
			}
			mustPG(t, s.TestCandidate(c, a, intent, "verified tree"))
			intent.Ref = PrivateRef("delivery", a, x.Round, 1, "")
			intent.ID, intent.Old = fixtureID(t), gitlocal.Absent
			mustPG(t, s.ApplyRef(c, a, intent, gitlocal.Ref{Repo: dir, Allowed: intent.Ref}))
			payload, e := json.Marshal(map[string]string{"acceptance": accepted, "tested": tip, "manifest": digest, "ref": intent.Ref})
			mustPG(t, e)
			if mode == "reopen" {
				mustPG(t, s.ReworkChild(c, a, ChildTarget{analysis.Task, x.Round, 1, lease.Children.Revision}, analysis.Result, analysis.Version, "analysis changed", "repeat analysis"))
				if f.number("SELECT count(*) FROM tasks WHERE owner_id=$1 AND task_id IN ($2,$3) AND generation=2 AND status='waiting' AND current_result_id IS NULL", a.OwnerID, code.Task, qc.Task) != 2 ||
					f.number("SELECT count(*) FROM integrations WHERE owner_id=$1 AND status='superseded' AND manifest_digest=$2", a.OwnerID, digest) != 1 ||
					f.number("SELECT count(*) FROM child_acceptances WHERE owner_id=$1 AND invalidated_at IS NULL", a.OwnerID) != 0 {
					t.Fatal("old graph retained")
				}
			}
			_, e = s.SubmitResult(c, a, parent.LeaseID, f.result, "publish", payload)
			if mode == "reopen" {
				if e == nil || f.number("SELECT count(*) FROM results WHERE owner_id=$1 AND task_id=$2", a.OwnerID, a.TaskID) != 0 {
					t.Fatal("obsolete parent")
				}
				return
			}
			mustPG(t, e)
			if f.number("SELECT count(*) FROM integrations WHERE owner_id=$1 AND status='committed'", a.OwnerID) != 1 || f.number("SELECT count(*) FROM integration_items WHERE owner_id=$1", a.OwnerID) != 1 {
				t.Fatal("wrong integration")
			}
		})
	}
}

func TestSupersededRound(t *testing.T) {
	for _, mode := range []string{"claim", "submit"} {
		t.Run(mode, func(t *testing.T) {
			f := scenario(t)
			a, s, c := f.req.Actor, f.first, f.ctx
			f.claim(true)
			mustPG(t, s.SaveCleanBase(c, f.req, 1))
			x := Expansion{f.req.LeaseID, fixtureID(t), []ChildSpec{f.spec()}, 1}
			mustPG(t, s.Expand(c, a, x))
			f.stop(f.req)
			r := f.offer(x.Children[0].ID, "one")
			if mode == "submit" {
				_, e := s.Claim(c, r)
				mustPG(t, e)
				_, e = s.StartAttempt(c, r.Actor, r.LeaseID, "start")
				mustPG(t, e)
			}
			// Isolate the round fence: leave the child's own pointers and graph revision intact.
			f.exec("UPDATE child_rounds SET status='superseded' WHERE owner_id=$1 AND round_id=$2", a.OwnerID, x.Round)
			if mode == "claim" {
				got, e := s.Claim(c, r)
				f.reject("old round claim", e, model.ErrorStaleDispatch, got)
			} else {
				got, e := s.SubmitResult(c, r.Actor, r.LeaseID, fixtureID(t), "late", []byte("{}"))
				f.reject("old round publish", e, model.ErrorStaleLease, got)
			}
			if f.number("SELECT count(*) FROM results WHERE owner_id=$1", a.OwnerID) != 0 {
				t.Fatal("published old result")
			}
		})
	}
}

func TestReplaceRoundWithLiveChild(t *testing.T) {
	f := scenario(t)
	a, s, c := f.req.Actor, f.first, f.ctx
	f.claim(true)
	mustPG(t, s.SaveCleanBase(c, f.req, 1))
	x := Expansion{f.req.LeaseID, fixtureID(t), []ChildSpec{f.spec()}, 1}
	mustPG(t, s.Expand(c, a, x))
	f.stop(f.req)
	// Model a blocked child becoming runnable after the parent resumes.
	id := x.Children[0].ID
	f.exec("UPDATE tasks SET status='waiting',blocked_by='[1]' WHERE owner_id=$1 AND task_id=$2", a.OwnerID, id)
	mustPG(t, s.ReadyParent(c, a, x.Round))
	parent, lease := f.runChild(a.TaskID)
	mustPG(t, s.SaveCleanBase(c, parent, 2))
	f.exec("UPDATE tasks SET status='ready',blocked_by='[]' WHERE owner_id=$1 AND task_id=$2", a.OwnerID, id)
	f.exec("INSERT INTO physical_slots(owner_id,resource_domain,slot_id,status) VALUES($1,$1::uuid::text,'two','free')", a.OwnerID)
	child := f.offer(id, "two")
	_, e := s.Claim(c, child)
	mustPG(t, e)
	_, e = s.StartAttempt(c, child.Actor, child.LeaseID, "start")
	mustPG(t, e)
	mustPG(t, s.Expand(c, a, Expansion{parent.LeaseID, fixtureID(t), []ChildSpec{f.spec()}, lease.Children.Revision}))
	if f.number("SELECT count(*) FROM attempts WHERE owner_id=$1 AND attempt_id=$2 AND status='revoked'", a.OwnerID, child.AttemptID) != 1 ||
		f.number("SELECT count(*) FROM physical_slots WHERE owner_id=$1 AND attempt_id=$2 AND status='quarantine'", a.OwnerID, child.AttemptID) != 1 {
		t.Fatal("old child execution still live")
	}
	got, e := s.SubmitResult(c, child.Actor, child.LeaseID, fixtureID(t), "late", []byte("{}"))
	f.reject("late child", e, model.ErrorStaleLease, got)
	f.stop(child)
}
