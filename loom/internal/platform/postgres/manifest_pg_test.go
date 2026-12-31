//go:build pg

package postgres

import (
	"encoding/json"
	"fmt"
	"strings"
	"testing"

	"github.com/ningzio/agent-todo/loom/internal/adapters/gitlocal"
)

func TestManifest(t *testing.T) {
	for _, mode := range []string{"replace", "remove", "dependent", "conflict"} {
		t.Run(mode, func(t *testing.T) {
			f := scenario(t)
			f.claim(true)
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
			A := gitlocal.Change{Task: fixtureID(t), Result: fixtureID(t), Version: 1, Base: base, Head: a1, Input: "a1"}
			B := gitlocal.Change{Task: fixtureID(t), Result: fixtureID(t), Version: 1, Base: base, Head: b1, Input: "b1"}
			m := gitlocal.Manifest{Round: fixtureID(t), Generation: 1, Base: base, Items: []gitlocal.Change{A, B}}
			build := func() (string, GitIntent, error) {
				digest, e := s.PlanIntegration(c, f.req, m)
				mustPG(t, e)
				ref := fmt.Sprintf("refs/loom/candidate/%s/%d", m.Round, m.Generation)
				w := gitlocal.Ref{Repo: dir, Allowed: ref}
				x := GitIntent{fixtureID(t), m.Round, f.req.LeaseID, m.Generation, 1, digest, ref, gitlocal.Absent, base}
				mustPG(t, s.ApplyRef(c, a, x, w, true))
				tip, err := m.Build(c, dir, func(i int, old, next string) error {
					x.ID, x.Old, x.Next = fixtureID(t), old, next
					if err := s.ApplyRef(c, a, x, w, true); err != nil {
						return err
					}
					f.exec(`INSERT INTO integration_steps(owner_id,parent_task_id,round_id,integration_generation,ordinal,step_no,expected_old_oid,source_head_oid,integrated_oid,effect_id,status,receipt) SELECT owner_id,$2,round_id,execution_generation,$3,1,expected_old_oid,$4,observed_oid,effect_id,'confirmed',jsonb_build_object('oid',observed_oid) FROM effects WHERE owner_id=$1 AND effect_id=$5 AND status='confirmed'`, a.OwnerID, a.TaskID, i, m.Items[i].Head, x.ID)
					return nil
				})
				return tip, x, err
			}
			old, prior, err := build()
			mustPG(t, err)
			if gitRun(t, dir, "show", old+":rejected") != "old" {
				t.Fatal("fixture")
			}
			A.Result = fixtureID(t)
			A.Version++
			A.Head = a2
			A.Input = "a2"
			B.Reused = true
			B.Revalidation = "independent"
			m.Generation++
			m.Items = []gitlocal.Change{A, B}
			switch mode {
			case "remove":
				m.Round = fixtureID(t)
				m.Items = []gitlocal.Change{B}
			case "dependent":
				m.Items[1].Requires = append(m.Items[1].Requires, fixtureID(t))
				if m.Validate() == nil {
					t.Fatal("stale dependency")
				}
				B.Reused = false
				B.Input = "b2"
				B.Result = fixtureID(t)
				B.Version++
				B.Requires = append(B.Requires, A.Result)
				m.Items[1] = B
			case "conflict":
				m.Items[1].Head = a1
			}
			tip, x, err := build()
			if mode == "conflict" {
				if err == nil || !strings.Contains(err.Error(), "conflict") || f.number("SELECT count(*) FROM integration_steps WHERE owner_id=$1 AND integration_generation=2", a.OwnerID) != 1 {
					t.Fatal(err)
				}
				return
			}
			mustPG(t, err)
			if s.ApplyRef(c, a, prior, gitlocal.Ref{Repo: dir, Allowed: prior.Ref}, true) == nil {
				t.Fatal("obsolete promotion")
			}
			files := gitRun(t, dir, "ls-tree", "--name-only", tip)
			t.Log(old, tip, files)
			if strings.Contains(files, "rejected") || !strings.Contains(files, "checkpoint") || !strings.Contains(files, "y") || strings.Contains(files, "x") == (mode == "remove") {
				t.Fatal(files)
			}
			x.Ref = "refs/loom/delivery/" + string(m.Round)
			x.ID = fixtureID(t)
			x.Old = gitlocal.Absent
			x.Next = tip
			mustPG(t, s.ApplyRef(c, a, x, gitlocal.Ref{Repo: dir, Allowed: x.Ref}, true))
			if gitRun(t, dir, "rev-parse", x.Ref) != tip {
				t.Fatal("delivery")
			}
			if _, bad := s.SubmitResult(c, a, f.req.LeaseID, f.result, "unverified", json.RawMessage("{}")); bad == nil {
				t.Fatal("unverified result")
			}
			payload, e := json.Marshal(map[string]string{"tested": tip, "manifest": x.Manifest, "ref": x.Ref})
			mustPG(t, e)
			_, e = s.SubmitResult(c, a, f.req.LeaseID, f.result, "done", payload)
			mustPG(t, e)
			if f.number("SELECT count(*) FROM results WHERE owner_id=$1 AND payload->>'tested'=$2", a.OwnerID, tip) != 1 {
				t.Fatal("result")
			}
		})
	}
}
