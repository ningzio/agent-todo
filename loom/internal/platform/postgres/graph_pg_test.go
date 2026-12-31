//go:build pg

package postgres

import (
	"encoding/json"
	"testing"

	"github.com/ningzio/agent-todo/loom/model"
)

func TestGraphBounds(t *testing.T) {
	for _, mode := range []string{"8", "9", "60", "61", "disabled", "secondLevel", "edit", "pin"} {
		t.Run(mode, func(t *testing.T) {
			f := scenario(t)
			a, c, s := f.req.Actor, f.ctx, f.first
			n := 8
			switch mode {
			case "9":
				n = 9
			case "60", "61":
				count := 51
				if mode == "61" {
					count++
				}
				f.exec("INSERT INTO tasks(owner_id,task_id,workflow_id,definition_rev,status,round_id) SELECT $1,gen_random_uuid(),$2,1,'succeeded',gen_random_uuid() FROM generate_series(1,$3::int)", a.OwnerID, a.WorkflowID, count)
			case "disabled":
				f.exec("UPDATE task_defs SET allow_expand=false WHERE owner_id=$1", a.OwnerID)
			case "secondLevel":
				parent, round := fixtureID(t), fixtureID(t)
				f.exec("UPDATE tasks SET parent_task_id=$2 WHERE owner_id=$1", a.OwnerID, parent)
				got, e := s.Claim(c, f.req)
				f.reject("orphan child", e, model.ErrorStaleDispatch, got)
				// Exercise the depth check with a live first-level child.
				f.exec("INSERT INTO tasks(owner_id,task_id,workflow_id,definition_rev,status,round_id) VALUES($1,$2,$3,1,'waiting_children',$4)", a.OwnerID, parent, a.WorkflowID, round)
				f.exec("INSERT INTO child_rounds(owner_id,parent_task_id,round_no,round_id,graph_rev,status) VALUES($1,$2,1,$3,1,'active')", a.OwnerID, parent, round)
				f.exec("UPDATE tasks SET round_id=$3 WHERE owner_id=$1 AND task_id=$2", a.OwnerID, a.TaskID, round)
				f.exec("UPDATE assignments SET round_id=$3 WHERE owner_id=$1 AND task_id=$2", a.OwnerID, a.TaskID, round)
			case "edit":
				n = 1
			case "pin":
				f.exec("UPDATE task_defs SET pin=jsonb_build_object('agent_id',$2::text) WHERE owner_id=$1", a.OwnerID, string(fixtureID(t)))
				if _, e := s.Claim(c, f.req); e == nil {
					t.Fatal("pin mismatch")
				}
				return
			}
			f.claim(true)
			mustPG(t, s.SaveCleanBase(c, f.req, 1))
			x := Expansion{Lease: f.req.LeaseID, Round: fixtureID(t), GraphRevision: 1}
			for range n {
				x.Children = append(x.Children, f.spec())
			}
			e := s.Expand(c, a, x)
			if mode == "secondLevel" {
				f.reject("second-level expansion", e, model.ErrorConflict, nil)
				return
			}
			if mode == "9" || mode == "61" || mode == "disabled" {
				if e == nil {
					t.Fatal("invalid expansion")
				}
				return
			}
			mustPG(t, e)
			if mode != "edit" {
				return
			}
			child := x.Children[0].ID
			x.Children = []ChildSpec{f.spec()}
			x.GraphRevision = 2
			mustPG(t, s.EditRound(c, a, x, child, json.RawMessage(`{"updated":true}`)))
			if s.EditRound(c, a, x, child, json.RawMessage("{}")) == nil {
				t.Fatal("stale graph")
			}
			x.GraphRevision++
			x.Children = nil
			f.exec("UPDATE tasks SET fence=1 WHERE owner_id=$1 AND task_id=$2", a.OwnerID, child)
			if s.EditRound(c, a, x, child, json.RawMessage("{}")) == nil {
				t.Fatal("started child")
			}
			f.exec("UPDATE child_rounds SET status='superseded' WHERE owner_id=$1", a.OwnerID)
			x.Children = []ChildSpec{f.spec()}
			if s.EditRound(c, a, x, "", nil) == nil {
				t.Fatal("old round")
			}
		})
	}
}
