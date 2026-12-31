package postgres

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"time"

	"github.com/ningzio/agent-todo/loom/internal/graph"
	"github.com/ningzio/agent-todo/loom/model"
)

type Expansion struct {
	Lease, Round  model.ID
	Children      []model.ID
	GraphRevision int64
}

// Expand creates independent child tasks inheriting the pinned parent policy.
// The immutable receipt is also the resume record.
func (s *A3A4Store) Expand(ctx context.Context, a A3A4Actor, x Expansion) error {
	if len(x.Children) == 0 || len(x.Children) > graph.SuggestedRoundTaskCountLimit {
		return operationError(model.ErrorInvalidArgument, nil)
	}
	if err := s.preflight(a, "task.expand"); err != nil {
		return err
	}
	tx, err := beginA3A4(ctx, s.db)
	if err != nil {
		return err
	}
	defer rollbackA3A4(tx)
	var trace []string
	if err = lockActor(ctx, tx, a, &trace); err != nil {
		return err
	}
	snap, err := s.authorize(ctx, tx, a, "task.expand")
	if err != nil {
		return err
	}
	var rev int64
	if err = tx.QueryRowContext(ctx, `SELECT graph_rev FROM workflows WHERE owner_id=$1 AND workflow_id=$2 AND project_id=$3 AND status='running' FOR UPDATE`, a.OwnerID, a.WorkflowID, a.ProjectID).Scan(&rev); err != nil {
		return err
	}
	domain, _, err := lockAgentAndInstance(ctx, tx, a, &trace)
	if err != nil {
		return err
	}
	_, raw, err := digestJSON(struct {
		Expansion
		Auth authSnapshot
	}{x, snap})
	if err != nil {
		return err
	}
	var same bool
	err = tx.QueryRowContext(ctx, `SELECT y.expand_receipt=$4::jsonb FROM parent_yields y JOIN tasks t ON t.owner_id=y.owner_id AND t.task_id=y.parent_task_id AND t.generation=y.parent_generation AND t.round_id=y.round_id WHERE y.owner_id=$1 AND y.parent_task_id=$2 AND y.round_id=$3`, a.OwnerID, a.TaskID, x.Round, raw).Scan(&same)
	if err == nil {
		if !same {
			return operationError(model.ErrorIdempotencyConflict, nil)
		}
		return commitAuthorized(ctx, tx, a, time.Time{}, "", trace)
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return err
	}
	if rev != x.GraphRevision {
		return operationError(model.ErrorConflict, nil)
	}
	st, err := s.lockLeaseContext(ctx, tx, a, x.Lease, snap, "task.expand", domain, &trace)
	if err != nil {
		return err
	}
	if st.attemptStatus != "running" {
		return operationError(model.ErrorStaleLease, nil)
	}
	var allowed bool
	err = tx.QueryRowContext(ctx, `SELECT t.parent_task_id IS NULL AND t.round_id IS NULL AND d.allow_expand AND
 (SELECT count(*) FROM tasks WHERE owner_id=$1 AND workflow_id=$3)+$4<=60
 FROM tasks t JOIN task_defs d USING(owner_id,task_id,definition_rev) WHERE t.owner_id=$1 AND t.task_id=$2`, a.OwnerID, a.TaskID, a.WorkflowID, len(x.Children)).Scan(&allowed)
	if err != nil {
		return err
	}
	if !allowed {
		return operationError(model.ErrorConflict, nil)
	}
	if _, err = tx.ExecContext(ctx, `INSERT INTO child_rounds(owner_id,parent_task_id,round_no,round_id,graph_rev,status) VALUES($1,$2,1,$3,$4,'active')`, a.OwnerID, a.TaskID, x.Round, rev+1); err != nil {
		return err
	}
	if err = createChildren(ctx, tx, a, x, st.definitionRev); err != nil {
		return err
	}
	if err = quarantine(ctx, tx, a.OwnerID, st.hint.attemptID); err != nil {
		return err
	}
	if _, err = tx.ExecContext(ctx, `INSERT INTO parent_yields(owner_id,parent_task_id,parent_generation,round_id,yield_no,expand_receipt,status) VALUES($1,$2,$3,$4,1,$5,'waiting')`, a.OwnerID, a.TaskID, st.taskGeneration, x.Round, raw); err != nil {
		return err
	}
	for _, stmt := range []struct {
		q  string
		id model.ID
	}{
		{`UPDATE workflows SET graph_rev=graph_rev+1 WHERE owner_id=$1 AND workflow_id=$2`, a.WorkflowID},
		{`UPDATE attempts SET status='suspended' WHERE owner_id=$1 AND attempt_id=$2`, st.hint.attemptID},
		{`UPDATE leases SET expires_at=now() WHERE owner_id=$1 AND lease_id=$2`, x.Lease},
	} {
		if _, err = tx.ExecContext(ctx, stmt.q, a.OwnerID, stmt.id); err != nil {
			return err
		}
	}
	if _, err = tx.ExecContext(ctx, `UPDATE tasks SET status='waiting_children',round_id=$3,active_lease_id=NULL,current_dispatch_id=NULL,current_dispatch_generation=NULL WHERE owner_id=$1 AND task_id=$2`, a.OwnerID, a.TaskID, x.Round); err != nil {
		return err
	}
	if err = appendA3A4Event(ctx, tx, a.OwnerID, a.WorkflowID, a.AgentID, a.RecoveryEpoch, "parent.yield", rev+1, map[string]any{"task_id": a.TaskID, "round_id": x.Round, "cancel_previous": true, "attempt": st.hint.attemptID}, &trace); err != nil {
		return err
	}
	return commitAuthorized(ctx, tx, a, st.leaseExpiresAt, model.ErrorStaleLease, trace)
}

func (s *A3A4Store) ReadyParent(ctx context.Context, a A3A4Actor, round model.ID) error {
	return s.protected(ctx, a, "task.expand", func(tx *sql.Tx, _ authSnapshot, _ int64) error {
		r, err := tx.ExecContext(ctx, `WITH ready AS (UPDATE parent_yields y SET status='ready' WHERE owner_id=$1 AND parent_task_id=$2 AND round_id=$3 AND status='waiting'
 AND EXISTS(SELECT FROM tasks WHERE owner_id=$1 AND parent_task_id=$2 AND round_id=$3)
 AND NOT EXISTS(SELECT FROM tasks WHERE owner_id=$1 AND parent_task_id=$2 AND round_id=$3 AND (active_lease_id IS NOT NULL OR status IN ('ready','running') OR (status='waiting' AND blocked_by='[]')))
 RETURNING parent_generation)
 UPDATE tasks SET status='ready' FROM ready WHERE owner_id=$1 AND task_id=$2 AND workflow_id=$4 AND round_id=$3 AND generation=ready.parent_generation AND status='waiting_children'`, a.OwnerID, a.TaskID, round, a.WorkflowID)
		if err != nil {
			return err
		}
		return requireOneRow(r, "parent ready")
	})
}

func createChildren(ctx context.Context, tx *sql.Tx, a A3A4Actor, x Expansion, definitionRev int64) error {
	needs, err := readBudgetNeeds(ctx, tx, a.OwnerID, a.TaskID, definitionRev)
	if err != nil {
		return err
	}
	for _, id := range x.Children {
		for i, n := range needs {
			if n.ScopeType == "task" {
				needs[i].ScopeID = id
			}
		}
		budget, e := json.Marshal(needs)
		if e != nil {
			return e
		}
		if _, err = tx.ExecContext(ctx, `INSERT INTO tasks(owner_id,task_id,workflow_id,parent_task_id,round_id,status,definition_rev) VALUES($1,$2,$3,$4,$5,'ready',1)`, a.OwnerID, id, a.WorkflowID, a.TaskID, x.Round); err != nil {
			return err
		}
		if _, err = tx.ExecContext(ctx, `INSERT INTO task_defs(owner_id,task_id,workflow_id,definition_rev,task_type,brief,acceptance,pin,budget,allow_expand,capability_requirements)
 SELECT owner_id,$2,workflow_id,1,task_type,brief,acceptance,pin,$3,false,capability_requirements FROM task_defs WHERE owner_id=$1 AND task_id=$4 AND definition_rev=$5`, a.OwnerID, id, budget, a.TaskID, definitionRev); err != nil {
			return err
		}
		if _, err = tx.ExecContext(ctx, `INSERT INTO budget_ledgers(owner_id,scope_type,scope_id,period_key,limit_units) SELECT owner_id,'task',$2,period_key,limit_units FROM budget_ledgers WHERE owner_id=$1 AND scope_type='task' AND scope_id=$3`, a.OwnerID, id, a.TaskID); err != nil {
			return err
		}
	}
	return nil
}

// EditRound appends children or revises the brief of an unstarted child.
// The delegated graph permission stays independent of the suspended lease.
func (s *A3A4Store) EditRound(ctx context.Context, a A3A4Actor, x Expansion, child model.ID, brief json.RawMessage) error {
	if len(x.Children) > 8 || len(x.Children) == 0 && child == "" {
		return operationError(model.ErrorInvalidArgument, nil)
	}
	if err := s.preflight(a, "graph.edit"); err != nil {
		return err
	}
	tx, err := beginA3A4(ctx, s.db)
	if err != nil {
		return err
	}
	defer rollbackA3A4(tx)
	var trace []string
	if err = lockActor(ctx, tx, a, &trace); err != nil {
		return err
	}
	if _, err = s.authorize(ctx, tx, a, "graph.edit"); err != nil {
		return err
	}
	var rev int64
	if err = tx.QueryRowContext(ctx, `UPDATE workflows SET graph_rev=graph_rev+1 WHERE owner_id=$1 AND workflow_id=$2 AND project_id=$3 AND status='running' AND graph_rev=$4 RETURNING graph_rev`, a.OwnerID, a.WorkflowID, a.ProjectID, x.GraphRevision).Scan(&rev); err != nil {
		return err
	}
	if _, _, err = lockAgentAndInstance(ctx, tx, a, &trace); err != nil {
		return err
	}
	var def int64
	err = tx.QueryRowContext(ctx, `SELECT t.definition_rev FROM tasks t JOIN child_rounds r ON r.owner_id=t.owner_id AND r.parent_task_id=t.task_id AND r.round_id=t.round_id
 WHERE t.owner_id=$1 AND t.workflow_id=$2 AND t.task_id=$3 AND t.round_id=$4 AND r.status='active' AND t.status='waiting_children'
 AND (SELECT count(*) FROM tasks WHERE owner_id=$1 AND workflow_id=$2)+$5<=60
 AND (SELECT count(*) FROM tasks WHERE owner_id=$1 AND round_id=$4 AND parent_task_id=$3)+$5<=8 FOR UPDATE`, a.OwnerID, a.WorkflowID, a.TaskID, x.Round, len(x.Children)).Scan(&def)
	if err != nil {
		return err
	}
	if child != "" {
		r, e := tx.ExecContext(ctx, `WITH revised AS (UPDATE tasks SET definition_rev=definition_rev+1 WHERE owner_id=$1 AND task_id=$2 AND parent_task_id=$3 AND round_id=$4 AND fence=0 AND current_dispatch_id IS NULL AND status IN ('ready','waiting') RETURNING definition_rev)
 INSERT INTO task_defs(owner_id,task_id,definition_rev,workflow_id,task_type,brief,acceptance,pin,budget,allow_expand,capability_requirements)
 SELECT owner_id,task_id,revised.definition_rev,workflow_id,task_type,$5,acceptance,pin,budget,false,capability_requirements FROM task_defs d,revised WHERE owner_id=$1 AND task_id=$2 AND d.definition_rev=revised.definition_rev-1`, a.OwnerID, child, a.TaskID, x.Round, []byte(brief))
		if e != nil {
			return e
		}
		if e = requireOneRow(r, "unstarted child"); e != nil {
			return e
		}
	}
	if err = createChildren(ctx, tx, a, x, def); err != nil {
		return err
	}
	if _, err = tx.ExecContext(ctx, "UPDATE child_rounds SET graph_rev=$3 WHERE owner_id=$1 AND round_id=$2", a.OwnerID, x.Round, rev); err != nil {
		return err
	}
	if err = appendA3A4Event(ctx, tx, a.OwnerID, a.WorkflowID, a.AgentID, a.RecoveryEpoch, "round.edited", rev, map[string]any{"task_id": a.TaskID, "round_id": x.Round}, &trace); err != nil {
		return err
	}
	return commitAuthorized(ctx, tx, a, time.Time{}, "", trace)
}
