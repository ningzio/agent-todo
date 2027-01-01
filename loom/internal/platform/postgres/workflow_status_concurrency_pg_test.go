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
	otherTask := addWorkflowTask(f)
	f.exec(`UPDATE workflows SET status='running' WHERE owner_id=$1 AND workflow_id=$2`, f.req.Actor.OwnerID, f.req.Actor.WorkflowID)
	f.exec(`UPDATE tasks SET status='succeeded' WHERE owner_id=$1 AND workflow_id=$2`, f.req.Actor.OwnerID, f.req.Actor.WorkflowID)

	holderPID, waiterPID := f.pid(f.first), f.pid(f.second)
	workRework, err := f.first.db.BeginTx(f.ctx, nil)
	mustPG(t, err)
	defer func() { _ = workRework.Rollback() }()
	var locked string
	mustPG(t, workRework.QueryRowContext(f.ctx, `SELECT status FROM workflows WHERE owner_id=$1 AND workflow_id=$2 FOR UPDATE`, f.req.Actor.OwnerID, f.req.Actor.WorkflowID).Scan(&locked))
	_, err = workRework.ExecContext(f.ctx, `UPDATE tasks SET generation=generation+1,status='waiting',current_dispatch_id=NULL,current_dispatch_generation=NULL,current_result_id=NULL,execution_failure_count=0 WHERE owner_id=$1 AND task_id=$2`, f.req.Actor.OwnerID, f.req.Actor.TaskID)
	mustPG(t, err)
	_, err = workRework.ExecContext(f.ctx, `UPDATE workflows SET status='running' WHERE owner_id=$1 AND workflow_id=$2`, f.req.Actor.OwnerID, f.req.Actor.WorkflowID)
	mustPG(t, err)

	refresh := asyncPG(func() (struct{}, error) {
		tx, err := f.second.db.BeginTx(f.ctx, nil)
		if err != nil {
			return struct{}{}, err
		}
		if err = refreshWorkflowStatus(f.ctx, tx, f.req.Actor.OwnerID, f.req.Actor.WorkflowID); err != nil {
			_ = tx.Rollback()
			return struct{}{}, err
		}
		return struct{}{}, tx.Commit()
	})
	f.blocked(holderPID, waiterPID, "workflows")
	mustPG(t, workRework.Commit())
	if result := <-refresh; result.err != nil {
		t.Fatalf("refresh after rework commit: %v", result.err)
	}
	var workflowStatus, taskStatus string
	mustPG(t, f.db.QueryRowContext(f.ctx, `SELECT w.status,t.status FROM workflows w JOIN tasks t USING(owner_id,workflow_id) WHERE w.owner_id=$1 AND w.workflow_id=$2 AND t.task_id=$3`, f.req.Actor.OwnerID, f.req.Actor.WorkflowID, f.req.Actor.TaskID).Scan(&workflowStatus, &taskStatus))
	if workflowStatus != "running" || taskStatus != "waiting" {
		t.Fatalf("status after locked rework/refresh workflow=%q task=%q, want running/waiting", workflowStatus, taskStatus)
	}
	if f.number(`SELECT count(*) FROM tasks WHERE owner_id=$1 AND workflow_id=$2 AND task_id=$3 AND status='succeeded'`, f.req.Actor.OwnerID, f.req.Actor.WorkflowID, otherTask) != 1 {
		t.Fatal("the other completed Task changed while refresh waited")
	}
	assertReworkedTaskCanBeClaimed(t, f)
}

func TestWorkflowStatusConcurrentReworkAndSubmit(t *testing.T) {
	t.Run("rework holds Workflow lock before submit", func(t *testing.T) {
		f := scenario(t)
		otherTask := addWorkflowTask(f)
		rootResult := completeWorkflowTask(f, f.first, f.req)
		otherRequest := f.offer(otherTask, "one")
		claimWorkflowTask(t, f, f.first, otherRequest)

		holderPID, waiterPID := f.pid(f.first), f.pid(f.second)
		reached, resume := f.pause("rework_status")
		var releaseOnce sync.Once
		resumeOnce := func() { releaseOnce.Do(resume) }
		defer resumeOnce()
		rework := asyncPG(func() (struct{}, error) {
			return struct{}{}, f.first.Rework(f.ctx, f.req.Actor, rootResult, 1, "retry after review", "apply the requested correction")
		})
		awaitPause(f, reached, rework)
		submit := asyncPG(func() (model.ID, error) {
			return f.second.SubmitResult(f.ctx, otherRequest.Actor, otherRequest.LeaseID, fixtureID(t), "submit-other", json.RawMessage(`{"done":true}`))
		})
		f.blocked(holderPID, waiterPID, "workflows")
		resumeOnce()
		if result := <-rework; result.err != nil {
			t.Fatalf("rework: %v", result.err)
		}
		if result := <-submit; result.err != nil {
			t.Fatalf("submit concurrent Task: %v", result.err)
		}
		f.first.observe = nil
		assertReworkedTaskCanBeClaimed(t, f)
	})

	t.Run("submit completes before rework", func(t *testing.T) {
		f := scenario(t)
		otherTask := addWorkflowTask(f)
		rootResult := completeWorkflowTask(f, f.first, f.req)
		otherRequest := f.offer(otherTask, "one")
		claimWorkflowTask(t, f, f.first, otherRequest)
		if _, err := f.first.SubmitResult(f.ctx, otherRequest.Actor, otherRequest.LeaseID, fixtureID(t), "submit-other", json.RawMessage(`{"done":true}`)); err != nil {
			t.Fatalf("submit concurrent Task: %v", err)
		}

		var before string
		mustPG(t, f.db.QueryRowContext(f.ctx, `SELECT status FROM workflows WHERE owner_id=$1 AND workflow_id=$2`, f.req.Actor.OwnerID, f.req.Actor.WorkflowID).Scan(&before))
		if before != "succeeded" {
			t.Fatalf("Workflow before rework = %q, want succeeded", before)
		}
		if err := f.first.Rework(f.ctx, f.req.Actor, rootResult, 1, "retry after review", "apply the requested correction"); err != nil {
			t.Fatalf("rework after submit: %v", err)
		}
		assertReworkedTaskCanBeClaimed(t, f)
	})
}

func addWorkflowTask(f *pgCase) model.ID {
	f.t.Helper()
	a := f.req.Actor
	task := fixtureID(f.t)
	f.exec(`INSERT INTO tasks(owner_id,task_id,workflow_id,status,definition_rev) VALUES($1,$2,$3,'ready',1)`, a.OwnerID, task, a.WorkflowID)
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

func completeWorkflowTask(f *pgCase, store *A3A4Store, request ClaimRequest) model.ID {
	f.t.Helper()
	claimWorkflowTask(f.t, f, store, request)
	result := fixtureID(f.t)
	if _, err := store.SubmitResult(f.ctx, request.Actor, request.LeaseID, result, "submit-root", json.RawMessage(`{"done":true}`)); err != nil {
		f.t.Fatalf("submit initial Task: %v", err)
	}
	return result
}

func claimWorkflowTask(t *testing.T, f *pgCase, store *A3A4Store, request ClaimRequest) {
	t.Helper()
	if _, err := store.Claim(f.ctx, request); err != nil {
		t.Fatalf("claim Task %s: %v", request.Actor.TaskID, err)
	}
	if _, err := store.StartAttempt(f.ctx, request.Actor, request.LeaseID, "start-"+string(request.LeaseID)); err != nil {
		t.Fatalf("start Task %s: %v", request.Actor.TaskID, err)
	}
}

func assertReworkedTaskCanBeClaimed(t *testing.T, f *pgCase) {
	t.Helper()
	var workflowStatus, taskStatus string
	mustPG(t, f.db.QueryRowContext(f.ctx, `SELECT w.status,t.status FROM workflows w JOIN tasks t USING(owner_id,workflow_id) WHERE w.owner_id=$1 AND w.workflow_id=$2 AND t.task_id=$3`, f.req.Actor.OwnerID, f.req.Actor.WorkflowID, f.req.Actor.TaskID).Scan(&workflowStatus, &taskStatus))
	if workflowStatus != "running" || taskStatus != "waiting" {
		t.Fatalf("persisted rework state workflow=%q task=%q, want running/waiting", workflowStatus, taskStatus)
	}
	f.exec(`UPDATE tasks SET status='ready' WHERE owner_id=$1 AND task_id=$2 AND workflow_id=$3 AND status='waiting'`, f.req.Actor.OwnerID, f.req.Actor.TaskID, f.req.Actor.WorkflowID)
	request := f.offer(f.req.Actor.TaskID, "one")
	if _, err := f.first.Claim(f.ctx, request); err != nil {
		t.Fatalf("claim reworked Task: %v", err)
	}
	var persisted string
	mustPG(t, f.db.QueryRowContext(f.ctx, `SELECT status FROM workflows WHERE owner_id=$1 AND workflow_id=$2`, f.req.Actor.OwnerID, f.req.Actor.WorkflowID).Scan(&persisted))
	if persisted != "running" {
		t.Fatalf("Workflow after reworked Task claim = %q, want running", persisted)
	}
}
