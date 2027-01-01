//go:build pg

package postgres

import (
	"testing"
)

func TestWorkflowStatusRecomputedFromTasks(t *testing.T) {
	for _, test := range []struct {
		name           string
		rootStatus     string
		otherStatus    string
		workflowStatus string
		want           string
	}{
		{name: "single successful task", rootStatus: "succeeded", workflowStatus: "running", want: "succeeded"},
		{name: "partial success remains running", rootStatus: "succeeded", otherStatus: "ready", workflowStatus: "running", want: "running"},
		{name: "all tasks succeeded", rootStatus: "succeeded", otherStatus: "succeeded", workflowStatus: "running", want: "succeeded"},
		{name: "terminal failure wins", rootStatus: "succeeded", otherStatus: "failed", workflowStatus: "running", want: "failed"},
		{name: "cancelled workflow remains cancelled", rootStatus: "cancelled", otherStatus: "cancelled", workflowStatus: "cancelled", want: "cancelled"},
	} {
		t.Run(test.name, func(t *testing.T) {
			db := fixturePool(t)
			mustPG(t, ApplyMigrations(t.Context(), db))
			f := newPGCase(t, db, false)
			f.exec(`UPDATE workflows SET status=$3 WHERE owner_id=$1 AND workflow_id=$2`, f.req.Actor.OwnerID, f.req.Actor.WorkflowID, test.workflowStatus)
			f.exec(`UPDATE tasks SET status=$3 WHERE owner_id=$1 AND task_id=$2`, f.req.Actor.OwnerID, f.req.Actor.TaskID, test.rootStatus)
			if test.otherStatus != "" {
				otherTask := fixtureID(t)
				f.exec(`INSERT INTO tasks(owner_id,task_id,workflow_id,status,definition_rev) VALUES($1,$2,$3,$4,1)`, f.req.Actor.OwnerID, otherTask, f.req.Actor.WorkflowID, test.otherStatus)
			}
			tx, err := f.db.BeginTx(f.ctx, nil)
			mustPG(t, err)
			mustPG(t, refreshWorkflowStatus(f.ctx, tx, f.req.Actor.OwnerID, f.req.Actor.WorkflowID))
			mustPG(t, tx.Commit())
			var got string
			mustPG(t, f.db.QueryRowContext(f.ctx, `SELECT status FROM workflows WHERE owner_id=$1 AND workflow_id=$2`, f.req.Actor.OwnerID, f.req.Actor.WorkflowID).Scan(&got))
			if got != test.want {
				t.Fatalf("persisted Workflow status = %q, want %q", got, test.want)
			}
		})
	}
}
