//go:build pg

package postgres

import (
	"context"
	"encoding/json"
	"os/exec"
	"syscall"
	"testing"

	"github.com/ningzio/agent-todo/loom/model"
)

func (f *pgCase) alloc() Allocation {
	a := f.req.Actor
	return Allocation{a.OwnerID, a.InstanceID, f.req.AttemptID, string(a.OwnerID), f.req.SlotID, a.InstanceGeneration}
}

func (f *pgCase) number(q string, args ...any) int {
	f.t.Helper()
	var n int
	mustPG(f.t, f.db.QueryRowContext(f.ctx, q, args...).Scan(&n))
	f.t.Log(q, n)
	return n
}

func (f *pgCase) other(separate bool) ClaimRequest {
	t := f.t
	r := f.req
	r.LeaseID, r.LaunchID, r.AttemptID, r.DispatchID = fixtureID(t), fixtureID(t), fixtureID(t), fixtureID(t)
	r.Actor.WorkflowID, r.Actor.TaskID = fixtureID(t), fixtureID(t)
	if separate {
		r.Actor.InstanceID = fixtureID(t)
		r.SlotID = string(r.Actor.InstanceID)
	}
	a := r.Actor
	session := f.session
	session.TaskID = a.TaskID
	session.InstanceID = a.InstanceID
	if separate {
		f.instance(session, r.SlotID)
	} else {
		_, _, err := f.first.SetTaskSessionPermissions(f.ctx, session)
		mustPG(t, err)
	}
	f.exec("INSERT INTO workflows(owner_id,workflow_id,project_id,status) VALUES($1,$2,$3,'running')", a.OwnerID, a.WorkflowID, a.ProjectID)
	f.exec("INSERT INTO tasks(owner_id,task_id,workflow_id,definition_rev,status,current_dispatch_id,current_dispatch_generation) VALUES($1,$2,$3,1,'ready',$4,1)", a.OwnerID, a.TaskID, a.WorkflowID, r.DispatchID)
	budget, err := json.Marshal([]BudgetNeed{{"task", a.TaskID, "test", 3}, {"project", a.ProjectID, "test", 3}, {"owner", a.OwnerID, "test", 3}, {"workflow", a.WorkflowID, "test", 3}})
	mustPG(t, err)
	f.exec("INSERT INTO task_defs(owner_id,task_id,workflow_id,definition_rev,task_type,brief,acceptance,budget) VALUES($1,$2,$3,1,'fixture','{}','{}',$4)", a.OwnerID, a.TaskID, a.WorkflowID, budget)
	f.exec("INSERT INTO budget_ledgers(owner_id,scope_type,scope_id,period_key,limit_units) VALUES($1,'workflow',$2,'test',30)", a.OwnerID, a.WorkflowID)
	f.exec("INSERT INTO budget_ledgers(owner_id,scope_type,scope_id,period_key,limit_units) VALUES($1,'task',$2,'test',30)", a.OwnerID, a.TaskID)
	f.exec(`INSERT INTO assignments(owner_id,dispatch_id,project_id,workflow_id,task_id,generation,graph_rev,agent_id,instance_binding_key,recovery_epoch,dispatch_expires_at,status,authorization_binding)
 SELECT owner_id,$2,project_id,$3,$4,1,1,agent_id,'unbound',recovery_epoch,dispatch_expires_at,'offered',authorization_binding FROM assignments WHERE owner_id=$1 AND dispatch_id=$5`, a.OwnerID, r.DispatchID, a.WorkflowID, a.TaskID, f.req.DispatchID)
	return r
}

func TestResources(t *testing.T) {
	for _, mode := range []string{"expire", "cancel", "slot", "budget"} {
		t.Run(mode, func(t *testing.T) {
			f := scenario(t)
			a, c, s := f.req.Actor, f.ctx, f.first
			r := f.other(mode == "budget")
			if mode == "slot" || mode == "budget" {
				table := "agent_instances"
				code := model.ErrorAlreadyClaimed
				if mode == "budget" {
					table = "budget_ledgers"
					code = model.ErrorQuotaExceeded
					f.exec("UPDATE budget_ledgers SET limit_units=3 WHERE owner_id=$1 AND scope_type='owner'", a.OwnerID)
				}
				holder, waiter := f.pid(s), f.pid(f.second)
				reached, resume := f.pause("claim")
				first := asyncPG(func() (ClaimResult, error) { return s.Claim(c, f.req) })
				awaitPause(f, reached, first)
				second := asyncPG(func() (ClaimResult, error) { return f.second.Claim(c, r) })
				f.blocked(holder, waiter, table)
				resume()
				mustPG(t, (<-first).err)
				loser := <-second
				f.reject("last "+mode, loser.err, code, loser.value)
				if f.number("SELECT count(*) FROM leases WHERE owner_id=$1", a.OwnerID) != 1 {
					t.Fatal("oversold")
				}
				return
			}
			f.claim(true)
			proc := exec.CommandContext(c, "sleep", "30")
			mustPG(t, proc.Start())
			defer func() {
				if proc.ProcessState == nil {
					_ = proc.Process.Kill()
					_ = proc.Wait()
				}
			}()
			if mode == "expire" {
				f.exec("UPDATE leases SET expires_at=now() WHERE owner_id=$1", a.OwnerID)
			}
			mustPG(t, s.Interrupt(c, a, f.req.LeaseID, mode == "cancel"))
			mustPG(t, proc.Process.Signal(syscall.Signal(0)))
			if _, err := s.Claim(c, r); err == nil {
				t.Fatal("occupied")
			}
			if err := s.RevalidateEffect(c, a, f.req.LeaseID); err == nil {
				t.Fatal("late effect")
			}
			if _, err := s.StartAttempt(c, a, f.req.LeaseID, "late"); err == nil {
				t.Fatal("late start")
			}
			if _, err := s.ReportProgress(c, a, f.req.LeaseID, "late", 1); err == nil {
				t.Fatal("late progress")
			}
			if _, err := s.SubmitResult(c, a, f.req.LeaseID, f.result, "late", json.RawMessage("{}")); err == nil {
				t.Fatal("late result")
			}
			if f.number("SELECT count(*) FROM wake_outbox WHERE owner_id=$1 AND delivered_at IS NULL", a.OwnerID) != 1 {
				t.Fatal("signal")
			}
			mustPG(t, proc.Process.Signal(syscall.SIGTERM))
			f.exec("UPDATE wake_outbox SET delivered_at=now() WHERE owner_id=$1", a.OwnerID)
			_ = proc.Wait()
			mustPG(t, s.ConfirmStop(c, f.alloc(), f.proof("stop", f.alloc())))
			if f.number("SELECT sum(unknown_units) FROM budget_reservations WHERE owner_id=$1", a.OwnerID) != 12 {
				t.Fatal("lost reservation")
			}
			mustPG(t, s.Account(c, a.OwnerID, f.req.AttemptID, 5, false, "provider"))
			reply, err := s.Claim(c, r)
			f.reject("overshoot", err, model.ErrorQuotaExceeded, reply)
			mustPG(t, s.Account(c, a.OwnerID, f.req.AttemptID, 5, true, "settlement"))
			_, err = s.Claim(c, r)
			mustPG(t, err)
			if s.ConfirmStop(c, f.alloc(), "late") == nil {
				t.Fatal("stale ack")
			}
			if f.number("SELECT sum(consumed_units) FROM budget_ledgers WHERE owner_id=$1", a.OwnerID) != 20 {
				t.Fatal("billing")
			}
		})
	}
}

type fixtureSupervisor struct{ facts map[string]ProcessFact }

func (v *fixtureSupervisor) Observe(_ context.Context, ref string) (ProcessFact, error) {
	return v.facts[ref], nil
}

func (f *pgCase) proof(op string, p Allocation) string {
	id := string(fixtureID(f.t))
	f.first.Supervisor.(*fixtureSupervisor).facts[id] = ProcessFact{op, id, f.req.Actor.RecoveryEpoch, "waitpid", "queue drained", p, f.req.LeaseID}
	return id
}
