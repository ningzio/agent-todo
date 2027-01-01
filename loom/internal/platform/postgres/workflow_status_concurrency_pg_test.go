//go:build pg

package postgres

import (
	"encoding/json"
	"sync"
	"testing"

	"github.com/ningzio/agent-todo/loom/model"
)

func TestRefreshWorkflowStatusRecomputesAfterLockWait(t *testing.T) {
	f := scenario(t)
	otherTask := addWorkflowTask(f, "running")
	f.exec(`UPDATE tasks SET status='succeeded' WHERE owner_id=$1 AND task_id=$2`, f.req.Actor.OwnerID, f.req.Actor.TaskID)

	holderPID, waiterPID := f.pid(f.first), f.pid(f.second)
	rework, err := f.first.db.BeginTx(f.ctx, nil)
	mustPG(t, err)
	defer func() { _ = rework.Rollback() }()
	var locked string
	mustPG(t, rework.QueryRowContext(f.ctx, `SELECT status FROM workflows WHERE owner_id=$1 AND workflow_id=$2 FOR UPDATE`, f.req.Actor.OwnerID, f.req.Actor.WorkflowID).Scan(&locked))
	_, err = rework.ExecContext(f.ctx, `UPDATE tasks SET generation=generation+1,status='waiting',current_dispatch_id=NULL,current_dispatch_generation=NULL,current_result_id=NULL,execution_failure_count=0 WHERE owner_id=$1 AND task_id=$2`, f.req.Actor.OwnerID, f.req.Actor.TaskID)
	mustPG(t, err)
	_, err = rework.ExecContext(f.ctx, `UPDATE workflows SET status='running' WHERE owner_id=$1 AND workflow_id=$2`, f.req.Actor.OwnerID, f.req.Actor.WorkflowID)
	mustPG(t, err)

	refresh := asyncPG(func() (struct{}, error) {
		tx, err := f.second.db.BeginTx(f.ctx, nil)
		if err != nil {
			return struct{}{}, err
		}
		defer rollbackA3A4(tx)
		if _, err = tx.ExecContext(f.ctx, `UPDATE tasks SET status='succeeded' WHERE owner_id=$1 AND task_id=$2`, f.req.Actor.OwnerID, otherTask); err != nil {
			return struct{}{}, err
		}
		if err = refreshWorkflowStatus(f.ctx, tx, f.req.Actor.OwnerID, f.req.Actor.WorkflowID); err != nil {
			return struct{}{}, err
		}
		return struct{}{}, tx.Commit()
	})
	f.blocked(holderPID, waiterPID, "workflows")
	mustPG(t, rework.Commit())
	if result := <-refresh; result.err != nil {
		t.Fatalf("refresh after rework commit: %v", result.err)
	}
	var workflowStatus, taskStatus string
	mustPG(t, f.db.QueryRowContext(f.ctx, `SELECT w.status,t.status FROM workflows w JOIN tasks t USING(owner_id,workflow_id) WHERE w.owner_id=$1 AND w.workflow_id=$2 AND t.task_id=$3`, f.req.Actor.OwnerID, f.req.Actor.WorkflowID, f.req.Actor.TaskID).Scan(&workflowStatus, &taskStatus))
	if workflowStatus != "running" || taskStatus != "waiting" {
		t.Fatalf("status after locked rework/refresh workflow=%q task=%q, want running/waiting", workflowStatus, taskStatus)
	}
	if f.number(`SELECT count(*) FROM tasks WHERE owner_id=$1 AND workflow_id=$2 AND task_id=$3 AND status='succeeded'`, f.req.Actor.OwnerID, f.req.Actor.WorkflowID, otherTask) != 1 {
		t.Fatal("the concurrent Task did not commit")
	}
}

func TestWorkflowStatusConcurrentReworkAndSubmit(t *testing.T) {
	for _, order := range []string{"rework holds Workflow lock before submit", "submit completes before rework"} {
		t.Run(order, func(t *testing.T) {
			f := scenario(t)
			a := f.req.Actor
			// Give the reworked Task a satisfied dependency. refreshDependents
			// must make generation 2 ready without any manual state changes.
			target := addWorkflowTask(f, "waiting")
			other := addWorkflowTask(f, "ready")
			f.exec(`INSERT INTO task_edges(owner_id,workflow_id,edge_id,graph_rev,parent_task_id,child_task_id)
 VALUES($1,$2,$3,1,$4,$5)`, a.OwnerID, a.WorkflowID, fixtureID(t), a.TaskID, target)
			f.claim(true)
			_, err := f.first.SubmitResult(f.ctx, a, f.req.LeaseID, f.result, "upstream", json.RawMessage(`{}`))
			mustPG(t, err)
			done, _ := f.runChild(target)
			rejected, err := f.first.SubmitResult(f.ctx, done.Actor, done.LeaseID, fixtureID(t), "target", json.RawMessage(`{}`))
			mustPG(t, err)
			running, _ := f.runChild(other)
			result := fixtureID(t)
			submit := func() (model.ID, error) {
				return f.second.SubmitResult(f.ctx, running.Actor, running.LeaseID, result, "other", json.RawMessage(`{}`))
			}
			rework := func() (struct{}, error) {
				return struct{}{}, f.first.Rework(f.ctx, done.Actor, rejected, 1, "retry after review", "apply the requested correction")
			}
			if order == "rework holds Workflow lock before submit" {
				holder, waiter := f.pid(f.first), f.pid(f.second)
				reached, resume := f.pause("rework_status")
				release := sync.OnceFunc(resume)
				defer release()
				reworking := asyncPG(rework)
				awaitPause(f, reached, reworking)
				submitting := asyncPG(submit)
				f.blocked(holder, waiter, "workflows")
				release()
				mustPG(t, (<-reworking).err)
				mustPG(t, (<-submitting).err)
				f.first.observe = nil
			} else {
				_, err = submit()
				mustPG(t, err)
				if f.number(`SELECT count(*) FROM workflows WHERE owner_id=$1 AND workflow_id=$2 AND status='succeeded'`, a.OwnerID, a.WorkflowID) != 1 {
					t.Fatal("Workflow was not succeeded before rework")
				}
				_, err = rework()
				mustPG(t, err)
			}
			var workflowStatus, taskStatus string
			mustPG(t, f.db.QueryRowContext(f.ctx, `SELECT w.status,t.status FROM workflows w JOIN tasks t USING(owner_id,workflow_id)
 WHERE w.owner_id=$1 AND w.workflow_id=$2 AND t.task_id=$3 AND t.generation=2`, a.OwnerID, a.WorkflowID, target).Scan(&workflowStatus, &taskStatus))
			if workflowStatus != "running" || taskStatus != "ready" {
				t.Fatalf("persisted Workflow/Task = %s/%s, want running/ready", workflowStatus, taskStatus)
			}
			if f.number(`SELECT count(*) FROM tasks WHERE owner_id=$1 AND task_id=$2 AND status='succeeded' AND current_result_id=$3`, a.OwnerID, other, result) != 1 {
				t.Fatal("missing committed result of the other Task")
			}
			request := f.offer(target, "one")
			_, err = f.first.Claim(f.ctx, request)
			mustPG(t, err)
			if f.number(`SELECT count(*) FROM workflows WHERE owner_id=$1 AND workflow_id=$2 AND status='running'`, a.OwnerID, a.WorkflowID) != 1 {
				t.Fatal("Workflow stopped running after claim")
			}
		})
	}
}

func addWorkflowTask(f *pgCase, status string) model.ID {
	f.t.Helper()
	a := f.req.Actor
	task := fixtureID(f.t)
	f.exec(`INSERT INTO tasks(owner_id,task_id,workflow_id,status,definition_rev) VALUES($1,$2,$3,$4,1)`, a.OwnerID, task, a.WorkflowID, status)
	budget, err := json.Marshal([]BudgetNeed{
		{"task", task, "test", 3},
		{"project", a.ProjectID, "test", 3},
		{"owner", a.OwnerID, "test", 3},
		{"workflow", a.WorkflowID, "test", 3},
	})
	mustPG(f.t, err)
	f.exec(`INSERT INTO task_defs(owner_id,task_id,workflow_id,definition_rev,task_type,brief,acceptance,budget) VALUES($1,$2,$3,1,'fixture','{}','{}',$4)`, a.OwnerID, task, a.WorkflowID, budget)
	f.exec(`INSERT INTO budget_ledgers(owner_id,scope_type,scope_id,period_key,limit_units) VALUES($1,'task',$2,'test',30)`, a.OwnerID, task)
	return task
}
