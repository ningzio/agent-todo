package postgres

import (
	"context"
	"database/sql"

	"github.com/ningzio/agent-todo/loom/model"
)

// A child cannot prove currency from its own round_id alone. All execution
// queries use alias t for the task, under the workflow lock.
const currentRound = `(t.parent_task_id IS NULL OR EXISTS (
 SELECT FROM child_rounds crd JOIN tasks parent ON parent.owner_id=crd.owner_id
 AND parent.task_id=crd.parent_task_id AND parent.round_id=crd.round_id
 WHERE crd.owner_id=t.owner_id AND crd.parent_task_id=t.parent_task_id
 AND crd.round_id=t.round_id AND crd.status='active' AND parent.workflow_id=t.workflow_id))`

// Check both directions: an extra binding is as invalid as a missing edge.
func currentInputs(ctx context.Context, tx *sql.Tx, a A3A4Actor) error {
	var ok bool
	e := tx.QueryRowContext(ctx, `WITH target AS (SELECT * FROM tasks WHERE owner_id=$1 AND task_id=$2 AND workflow_id=$3),
 edges AS (SELECT e.* FROM task_edges e JOIN target t USING(owner_id,workflow_id) WHERE e.child_task_id=t.task_id),
 bindings AS (SELECT b.* FROM input_bindings b JOIN target USING(owner_id,task_id,generation))
 SELECT EXISTS(SELECT FROM target) AND NOT EXISTS(
 SELECT FROM edges e FULL JOIN bindings b USING(edge_id)
 LEFT JOIN tasks u ON u.owner_id=$1 AND u.workflow_id=$3 AND u.task_id=e.parent_task_id
 LEFT JOIN results r ON r.owner_id=$1 AND r.task_id=u.task_id AND r.result_id=u.current_result_id AND r.status='succeeded'
 WHERE b.binding_status IS DISTINCT FROM 'accepted' OR r.result_id IS NULL OR u.status IS DISTINCT FROM 'succeeded'
 OR r.result_id IS DISTINCT FROM b.result_id OR r.version IS DISTINCT FROM b.result_version
 OR encode(sha256(convert_to(jsonb_build_array(r.result_id,r.version,r.task_id,r.status,r.input_digest,r.payload,r.metrics)::text,'UTF8')),'hex') IS DISTINCT FROM b.result_digest)`, a.OwnerID, a.TaskID, a.WorkflowID).Scan(&ok)
	if e != nil {
		return e
	}
	if !ok {
		return operationError(model.ErrorStaleInput, nil)
	}
	return nil
}

// Only unsealed generations can acquire replacement bindings.
func refreshDependents(ctx context.Context, tx *sql.Tx, a A3A4Actor) error {
	_, err := tx.ExecContext(ctx, `INSERT INTO input_bindings(owner_id,task_id,generation,edge_id,binding_status,result_id,result_version,result_digest)
 SELECT t.owner_id,t.task_id,t.generation,e.edge_id,'accepted',r.result_id,r.version,encode(sha256(convert_to(jsonb_build_array(r.result_id,r.version,r.task_id,r.status,r.input_digest,r.payload,r.metrics)::text,'UTF8')),'hex')
 FROM task_edges e JOIN tasks t ON t.owner_id=e.owner_id AND t.workflow_id=e.workflow_id AND t.task_id=e.child_task_id
 JOIN tasks u ON u.owner_id=e.owner_id AND u.workflow_id=e.workflow_id AND u.task_id=e.parent_task_id
 JOIN results r ON r.owner_id=u.owner_id AND r.result_id=u.current_result_id AND r.task_id=u.task_id AND r.status='succeeded'
 WHERE t.owner_id=$1 AND t.workflow_id=$2 AND t.status='waiting' AND t.active_lease_id IS NULL
 AND NOT EXISTS(SELECT FROM inputs i WHERE i.owner_id=t.owner_id AND i.task_id=t.task_id AND i.generation=t.generation)
 ON CONFLICT(owner_id,task_id,generation,edge_id) DO UPDATE SET binding_status='accepted',result_id=excluded.result_id,result_version=excluded.result_version,result_digest=excluded.result_digest`, a.OwnerID, a.WorkflowID)
	if err != nil {
		return err
	}
	_, err = tx.ExecContext(ctx, `UPDATE tasks t SET status='ready',blocked_by='[]' WHERE owner_id=$1 AND workflow_id=$2 AND status='waiting' AND active_lease_id IS NULL
 AND EXISTS(SELECT FROM task_edges e WHERE e.owner_id=t.owner_id AND e.workflow_id=t.workflow_id AND e.child_task_id=t.task_id)
 AND NOT EXISTS(SELECT FROM inputs i WHERE i.owner_id=t.owner_id AND i.task_id=t.task_id AND i.generation=t.generation)
 AND NOT EXISTS(SELECT FROM task_edges e LEFT JOIN input_bindings b ON b.owner_id=e.owner_id AND b.task_id=e.child_task_id AND b.edge_id=e.edge_id AND b.generation=t.generation WHERE e.owner_id=t.owner_id AND e.workflow_id=t.workflow_id AND e.child_task_id=t.task_id AND b.binding_status IS DISTINCT FROM 'accepted')`, a.OwnerID, a.WorkflowID)
	return err
}

func invalidateDownstream(ctx context.Context, tx *sql.Tx, a A3A4Actor) error {
	// Rework explicitly reopens sealed dependent generations. Historical inputs
	// and results remain immutable, including those of interrupted workers.
	rows, e := tx.QueryContext(ctx, `WITH RECURSIVE affected(id) AS (
 SELECT $3::uuid UNION SELECT e.child_task_id FROM task_edges e JOIN affected x ON e.parent_task_id=x.id WHERE e.owner_id=$1 AND e.workflow_id=$2)
 SELECT t.task_id FROM tasks t JOIN affected x ON x.id=t.task_id WHERE t.owner_id=$1 AND t.workflow_id=$2 AND t.task_id<>$3 ORDER BY t.task_id`, a.OwnerID, a.WorkflowID, a.TaskID)
	if e != nil {
		return e
	}
	defer func() { _ = rows.Close() }()
	var ids []model.ID
	for rows.Next() {
		var id model.ID
		if e = rows.Scan(&id); e != nil {
			return e
		}
		ids = append(ids, id)
	}
	if e = rows.Err(); e != nil {
		return e
	}
	for _, id := range ids {
		if e = retireExecution(ctx, tx, a.OwnerID, id); e != nil {
			return e
		}
		if _, e = tx.ExecContext(ctx, `UPDATE input_bindings b SET binding_status='invalidated' FROM tasks t WHERE b.owner_id=$1 AND b.task_id=$2 AND t.owner_id=b.owner_id AND b.task_id=t.task_id AND b.generation=t.generation`, a.OwnerID, id); e != nil {
			return e
		}
		if _, e = tx.ExecContext(ctx, `UPDATE tasks t SET generation=generation+CASE WHEN EXISTS(SELECT FROM inputs i WHERE i.owner_id=t.owner_id AND i.task_id=t.task_id AND i.generation=t.generation) THEN 1 ELSE 0 END,status='waiting',active_lease_id=NULL,current_dispatch_id=NULL,current_dispatch_generation=NULL,current_result_id=NULL,execution_failure_count=0,blocked_by=jsonb_build_array($3::text) WHERE owner_id=$1 AND task_id=$2`, a.OwnerID, id, string(a.TaskID)); e != nil {
			return e
		}
	}
	return nil
}

func retireExecution(ctx context.Context, tx *sql.Tx, owner, task model.ID) error {
	var attempt sql.NullString
	if err := tx.QueryRowContext(ctx, `SELECT l.attempt_id FROM tasks t LEFT JOIN leases l ON l.owner_id=t.owner_id AND l.lease_id=t.active_lease_id WHERE t.owner_id=$1 AND t.task_id=$2`, owner, task).Scan(&attempt); err != nil {
		return err
	}
	if attempt.Valid {
		if err := quarantine(ctx, tx, owner, model.ID(attempt.String)); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, "UPDATE attempts SET status='revoked' WHERE owner_id=$1 AND attempt_id=$2", owner, attempt.String); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, "UPDATE leases SET expires_at=now() WHERE owner_id=$1 AND attempt_id=$2", owner, attempt.String); err != nil {
			return err
		}
	}
	_, err := tx.ExecContext(ctx, "UPDATE assignments SET status='revoked' WHERE owner_id=$1 AND task_id=$2 AND status='offered'", owner, task)
	return err
}
