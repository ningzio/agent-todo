package postgres

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"github.com/ningzio/agent-todo/loom/model"
)

// Host operations below require an authenticated supervisor or billing authority.
// A physical allocation is identified independently of a logical lease.
type Allocation struct {
	Owner, Instance, Attempt model.ID
	Domain, Slot             string
	Generation               int64
}

// refreshWorkflowStatus derives the durable Workflow outcome from its Tasks.
// A cancelled Workflow keeps its established cancellation semantics.
func refreshWorkflowStatus(ctx context.Context, tx *sql.Tx, owner, workflow model.ID) error {
	// Acquire the shared Workflow lock before deriving status. Keep the task
	// aggregate in a separate statement so READ COMMITTED takes a fresh
	// snapshot after a transaction that held this lock has committed.
	var current string
	err := tx.QueryRowContext(ctx, `SELECT status FROM workflows
 WHERE owner_id=$1 AND workflow_id=$2 AND status IN ('open','running','cancelled') FOR UPDATE`, owner, workflow).Scan(&current)
	if errors.Is(err, sql.ErrNoRows) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("refresh Workflow status: %w", err)
	}
	var next string
	err = tx.QueryRowContext(ctx, `SELECT CASE
 WHEN $3='cancelled' THEN 'cancelled'
 WHEN EXISTS(SELECT 1 FROM tasks t WHERE t.owner_id=$1 AND t.workflow_id=$2 AND t.status NOT IN ('succeeded','failed','cancelled')) THEN 'running'
 WHEN EXISTS(SELECT 1 FROM tasks t WHERE t.owner_id=$1 AND t.workflow_id=$2 AND t.status='failed') THEN 'failed'
 WHEN NOT EXISTS(SELECT 1 FROM tasks t WHERE t.owner_id=$1 AND t.workflow_id=$2 AND t.status<>'succeeded') THEN 'succeeded'
 ELSE $3 END`, owner, workflow, current).Scan(&next)
	if err != nil {
		return fmt.Errorf("derive Workflow status: %w", err)
	}
	if _, err = tx.ExecContext(ctx, `UPDATE workflows SET status=$3,updated_at=now()
 WHERE owner_id=$1 AND workflow_id=$2 AND status=$4`, owner, workflow, next, current); err != nil {
		return fmt.Errorf("persist Workflow status: %w", err)
	}
	return nil
}

func (s *A3A4Store) ConfirmStop(ctx context.Context, p Allocation, evidence string) error {
	fact, e := s.fact(ctx, "stop", evidence)
	if e != nil || fact.Allocation != p {
		return operationError(model.ErrorBlocked, nil)
	}
	tx, e := beginA3A4(ctx, s.db)
	if e != nil {
		return e
	}
	defer rollbackA3A4(tx)
	r, err := tx.ExecContext(ctx, `UPDATE physical_slots s SET status='free',attempt_id=NULL,instance_id=NULL,instance_generation=NULL,stop_evidence_ref=$7,updated_at=now()
 WHERE owner_id=$1 AND resource_domain=$2 AND slot_id=$3 AND instance_id=$4 AND instance_generation=$5 AND attempt_id=$6
 AND EXISTS(SELECT 1 FROM attempts a WHERE a.owner_id=s.owner_id AND a.attempt_id=s.attempt_id AND a.instance_id=s.instance_id AND a.instance_generation=s.instance_generation AND a.status IN ('revoked','expired','suspended','completed','failed'))`, p.Owner, p.Domain, p.Slot, p.Instance, p.Generation, p.Attempt, evidence)
	if err != nil {
		return err
	}
	if err = requireOneRow(r, "confirmed stop"); err != nil {
		return err
	}
	if err = recordFact(ctx, tx, fact); err != nil {
		return err
	}
	return tx.Commit()
}

func quarantine(ctx context.Context, tx *sql.Tx, owner, attempt model.ID) error {
	for _, q := range []string{
		`UPDATE physical_slots SET status='quarantine' WHERE owner_id=$1 AND attempt_id=$2 AND status='occupied'`,
		`UPDATE budget_requests SET status='unknown' WHERE owner_id=$1 AND attempt_id=$2 AND status='reserved'`,
		`UPDATE budget_reservations SET unknown_units=reserved_units,status='unknown' WHERE owner_id=$1 AND attempt_id=$2 AND status='reserved'`,
		`UPDATE budget_request_reservations SET unknown_units=reserved_units,status='unknown' WHERE owner_id=$1 AND request_id IN (SELECT request_id FROM budget_requests WHERE owner_id=$1 AND attempt_id=$2) AND status='reserved'`,
	} {
		if _, err := tx.ExecContext(ctx, q, owner, attempt); err != nil {
			return err
		}
	}
	return nil
}

// Interrupt invalidates a running attempt. Cancellation covers the Workflow,
// expiry only the indicated lease. Neither implies physical termination.
func (s *A3A4Store) Interrupt(ctx context.Context, a A3A4Actor, lease model.ID, cancel bool) error {
	return s.interrupt(ctx, a, lease, cancel, nil)
}

// ExitWithoutResult is a supervisor observation, including a clean process exit.
// It never fabricates a successful Result or acknowledges physical cleanup.
func (s *A3A4Store) ExitWithoutResult(ctx context.Context, a A3A4Actor, lease model.ID, ref string) error {
	fact, e := s.fact(ctx, "exit", ref)
	if e != nil || fact.Lease != lease || fact.Allocation.Instance != a.InstanceID || fact.Allocation.Owner != a.OwnerID || fact.Allocation.Generation != a.InstanceGeneration || fact.Epoch != a.RecoveryEpoch {
		return operationError(model.ErrorBlocked, nil)
	}
	return s.interrupt(ctx, a, lease, false, &fact)
}

func (s *A3A4Store) interrupt(ctx context.Context, a A3A4Actor, lease model.ID, cancel bool, fact *ProcessFact) error {
	exit := fact != nil
	if !exit {
		if e := s.preflight(a, "task.cancel"); e != nil {
			return e
		}
		release, e := s.journal.admit(a)
		if e != nil {
			return e
		}
		defer release()
	}
	tx, err := beginA3A4(ctx, s.db)
	if err != nil {
		return err
	}
	defer rollbackA3A4(tx)
	var trace []string
	if !exit {
		if err = lockActor(ctx, tx, a, &trace); err != nil {
			return err
		}
		if _, err = s.authorize(ctx, tx, a, "task.cancel"); err != nil {
			return err
		}
	}
	var rev int64
	err = tx.QueryRowContext(ctx, `SELECT graph_rev FROM workflows WHERE owner_id=$1 AND workflow_id=$2 AND project_id=$3 AND status='running' FOR UPDATE`, a.OwnerID, a.WorkflowID, a.ProjectID).Scan(&rev)
	if err != nil {
		return err
	}
	if !exit {
		if _, _, err = lockAgentAndInstance(ctx, tx, a, &trace); err != nil {
			return err
		}
		if err = checkTarget(ctx, tx, a); err != nil {
			return err
		}
	} else {
		var matches bool
		if err = tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT FROM leases l JOIN physical_slots p USING(owner_id,attempt_id,instance_id,instance_generation)
 WHERE l.owner_id=$1 AND l.task_id=$2 AND l.lease_id=$3 AND l.attempt_id=$4 AND l.instance_id=$5 AND l.instance_generation=$6 AND p.resource_domain=$7 AND p.slot_id=$8)`, a.OwnerID, a.TaskID, lease, fact.Allocation.Attempt, a.InstanceID, a.InstanceGeneration, fact.Allocation.Domain, fact.Allocation.Slot).Scan(&matches); err != nil {
			return err
		}
		if !matches {
			return operationError(model.ErrorBlocked, nil)
		}
		if err = recordFact(ctx, tx, *fact); err != nil {
			return err
		}
	}
	var rows *sql.Rows
	if cancel {
		rows, err = tx.QueryContext(ctx, `SELECT t.task_id,l.attempt_id FROM tasks t LEFT JOIN leases l ON l.owner_id=t.owner_id AND l.lease_id=t.active_lease_id
WHERE t.owner_id=$1 AND t.workflow_id=$2 AND t.status NOT IN ('succeeded','failed','cancelled') ORDER BY t.task_id`, a.OwnerID, a.WorkflowID)
	} else {
		rows, err = tx.QueryContext(ctx, `SELECT t.task_id,l.attempt_id FROM tasks t LEFT JOIN leases l ON l.owner_id=t.owner_id AND l.lease_id=t.active_lease_id
WHERE t.owner_id=$1 AND t.workflow_id=$2 AND t.status NOT IN ('succeeded','failed','cancelled') AND t.task_id=$5 AND l.lease_id=$3 AND ($4 OR l.expires_at<=clock_timestamp()) ORDER BY t.task_id`, a.OwnerID, a.WorkflowID, lease, exit, a.TaskID)
	}
	if err != nil {
		return err
	}
	defer func() { _ = rows.Close() }()
	type item struct {
		task    model.ID
		attempt sql.NullString
	}
	var list []item
	for rows.Next() {
		var i item
		if err = rows.Scan(&i.task, &i.attempt); err != nil {
			return err
		}
		list = append(list, i)
	}
	if err = rows.Err(); err != nil {
		return err
	}
	if !cancel && len(list) != 1 {
		return operationError(model.ErrorConflict, nil)
	}
	if cancel {
		if _, err = tx.ExecContext(ctx, `UPDATE workflows SET status='cancelled' WHERE owner_id=$1 AND workflow_id=$2`, a.OwnerID, a.WorkflowID); err != nil {
			return err
		}
	}
	for _, i := range list {
		if i.attempt.Valid {
			id := model.ID(i.attempt.String)
			if err = quarantine(ctx, tx, a.OwnerID, id); err != nil {
				return err
			}
			if _, err = tx.ExecContext(ctx, `UPDATE attempts SET status=CASE WHEN $3 THEN 'revoked' WHEN $4 THEN 'failed' ELSE 'expired' END WHERE owner_id=$1 AND attempt_id=$2`, a.OwnerID, id, cancel, exit); err != nil {
				return err
			}
			if _, err = tx.ExecContext(ctx, `UPDATE leases SET expires_at=now() WHERE owner_id=$1 AND attempt_id=$2`, a.OwnerID, id); err != nil {
				return err
			}
		}
		var result any
		var failures int
		if !cancel {
			if err = tx.QueryRowContext(ctx, "UPDATE tasks SET execution_failure_count=execution_failure_count+1 WHERE owner_id=$1 AND task_id=$2 RETURNING execution_failure_count", a.OwnerID, i.task).Scan(&failures); err != nil {
				return err
			}
		}
		if cancel || failures >= 3 {
			id, e := model.NewID()
			if e != nil {
				return e
			}
			result = id
			if _, err = tx.ExecContext(ctx, `INSERT INTO results(owner_id,result_id,task_id,version,status,cause,input_digest,payload) SELECT $1,$2,$3,coalesce(max(version),0)+1,CASE WHEN $4 THEN 'cancelled' ELSE 'failed' END,CASE WHEN $4 THEN 'workflow' ELSE 'attempts_exhausted' END,coalesce((SELECT digest FROM inputs WHERE owner_id=$1 AND task_id=$3 ORDER BY generation DESC LIMIT 1),''),'{}' FROM results WHERE owner_id=$1 AND task_id=$3`, a.OwnerID, id, i.task, cancel); err != nil {
				return err
			}
		}
		if _, err = tx.ExecContext(ctx, `UPDATE assignments SET status='revoked' WHERE owner_id=$1 AND task_id=$2 AND status='offered'`, a.OwnerID, i.task); err != nil {
			return err
		}
		if _, err = tx.ExecContext(ctx, `UPDATE tasks SET active_lease_id=NULL,current_dispatch_id=NULL,current_dispatch_generation=NULL,current_result_id=$3,status=CASE WHEN $4 THEN 'cancelled' WHEN execution_failure_count>=3 THEN 'failed' ELSE 'ready' END WHERE owner_id=$1 AND task_id=$2`, a.OwnerID, i.task, result, cancel); err != nil {
			return err
		}
	}
	if err = refreshWorkflowStatus(ctx, tx, a.OwnerID, a.WorkflowID); err != nil {
		return err
	}
	payload := map[string]any{"cancel_previous": true, "workflow": a.WorkflowID, "whole_workflow": cancel}
	if lease != "" {
		payload["lease"] = lease
	}
	if err = appendA3A4Event(ctx, tx, a.OwnerID, a.WorkflowID, a.OwnerID, a.RecoveryEpoch, "cancel_requested", rev, payload, new([]string)); err != nil {
		return err
	}
	if !exit {
		return commitAuthorized(ctx, tx, a, time.Time{}, "", trace)
	}
	return tx.Commit()
}

// Account records cumulative provider usage. Overshoot leaves an unknown
// reservation and blocks subsequent claims until an authoritative settlement.
func (s *A3A4Store) Account(ctx context.Context, owner, attempt model.ID, usage int64, final bool, ref string) error {
	return s.AccountRequest(ctx, owner, attempt, string(attempt), usage, final, ref)
}

func (s *A3A4Store) AccountRequest(ctx context.Context, owner, attempt model.ID, request string, usage int64, final bool, ref string) error {
	if usage < 0 || ref == "" || request == "" {
		return operationError(model.ErrorInvalidArgument, nil)
	}
	var epoch string
	if e := s.db.QueryRowContext(ctx, "SELECT recovery_epoch FROM event_counters WHERE owner_id=$1 AND stream_id='root'", owner).Scan(&epoch); e != nil {
		return e
	}
	if e := s.register(ctx, owner, epoch, "usage", request, []any{attempt, usage, final, ref}); e != nil {
		return e
	}
	if a, ok := ctx.Value(operatorActor{}).(A3A4Actor); ok {
		return s.protected(ctx, a, "task.reconcile", func(tx *sql.Tx, _ authSnapshot, _ int64) error {
			var task model.ID
			if e := tx.QueryRowContext(ctx, "SELECT task_id FROM attempts WHERE owner_id=$1 AND attempt_id=$2", owner, attempt).Scan(&task); e != nil {
				return e
			}
			if task != a.TaskID {
				return operationError(model.ErrorPermissionDenied, nil)
			}
			return account(ctx, tx, owner, attempt, request, usage, final, ref)
		})
	}
	tx, err := beginA3A4(ctx, s.db)
	if err != nil {
		return err
	}
	defer rollbackA3A4(tx)
	if err = account(ctx, tx, owner, attempt, request, usage, final, ref); err != nil {
		return err
	}
	return tx.Commit()
}

func account(ctx context.Context, tx *sql.Tx, owner, attempt model.ID, request string, usage int64, final bool, ref string) error {
	var err error
	var units int64
	if err = tx.QueryRowContext(ctx, `SELECT requested_units FROM budget_requests WHERE owner_id=$1 AND attempt_id=$2 AND request_id=$3 AND status IN ('reserved','unknown') FOR UPDATE`, owner, attempt, request).Scan(&units); err != nil {
		return err
	}
	if !final && usage <= units {
		return errors.New("need authoritative settlement")
	}
	rows, err := tx.QueryContext(ctx, `SELECT b.ledger_key,b.reserved_units,b.confirmed_units FROM budget_request_reservations b JOIN budget_ledgers l ON l.owner_id=b.owner_id AND l.scope_type||'/'||l.scope_id||'/'||l.period_key=b.ledger_key WHERE b.owner_id=$1 AND b.request_id=$2 ORDER BY l.scope_type,l.scope_id,l.period_key FOR UPDATE OF l,b`, owner, request)
	if err != nil {
		return err
	}
	defer func() { _ = rows.Close() }()
	type share struct {
		k                   string
		reserved, confirmed int64
	}
	var shares []share
	for rows.Next() {
		var b share
		if err = rows.Scan(&b.k, &b.reserved, &b.confirmed); err != nil {
			return err
		}
		shares = append(shares, b)
	}
	if err = rows.Err(); err != nil {
		return err
	}
	if len(shares) != 4 {
		return operationError(model.ErrorBlocked, nil)
	}
	status := "unknown"
	if final {
		status = "settled"
	}
	for _, b := range shares {
		if usage < b.confirmed {
			return operationError(model.ErrorConflict, nil)
		}
		retain := b.reserved
		if final {
			retain = 0
		}
		r, e := tx.ExecContext(ctx, `UPDATE budget_ledgers SET reserved_units=reserved_units-$3,consumed_units=consumed_units+$4 WHERE owner_id=$1 AND scope_type||'/'||scope_id||'/'||period_key=$2 AND reserved_units>=$3`, owner, b.k, b.reserved-retain, usage-b.confirmed)
		if e != nil {
			return e
		}
		if e = requireOneRow(r, "billing ledger"); e != nil {
			return e
		}
		if _, e = tx.ExecContext(ctx, `UPDATE budget_request_reservations SET status=$4,reserved_units=$5,confirmed_units=$6,unknown_units=$5,source_ref=$7 WHERE owner_id=$1 AND request_id=$2 AND ledger_key=$3`, owner, request, b.k, status, retain, usage, ref); e != nil {
			return e
		}
		r, e = tx.ExecContext(ctx, `UPDATE budget_reservations SET status=agg.state,reserved_units=agg.res,confirmed_units=agg.used,unknown_units=agg.pending,source_ref=$4 FROM
 (SELECT CASE WHEN bool_and(b.status='settled') THEN 'settled' WHEN bool_or(b.status='unknown') THEN 'unknown' ELSE 'reserved' END state,sum(b.reserved_units) res,sum(b.confirmed_units) used,sum(b.unknown_units) pending FROM budget_request_reservations b JOIN budget_requests q USING(owner_id,request_id) WHERE b.owner_id=$1 AND q.attempt_id=$2 AND b.ledger_key=$3) agg
 WHERE owner_id=$1 AND attempt_id=$2 AND ledger_key=$3`, owner, attempt, b.k, ref)
		if e != nil {
			return e
		}
		if e = requireOneRow(r, "billing share"); e != nil {
			return e
		}
	}
	if _, err = tx.ExecContext(ctx, `UPDATE budget_requests SET status=$3,source_ref=$4 WHERE owner_id=$1 AND request_id=$2`, owner, request, status, ref); err != nil {
		return err
	}
	return nil
}

// ConfirmRestart is called only after the supervisor verifies the old instance
// cannot survive. Active attempts must first lose their logical authority.
func (s *A3A4Store) ConfirmRestart(ctx context.Context, a A3A4Actor, evidence string) error {
	fact, fe := s.fact(ctx, "restart", evidence)
	if fe != nil || fact.Allocation.Instance != a.InstanceID || fact.Allocation.Owner != a.OwnerID || fact.Allocation.Generation != a.InstanceGeneration || fact.Epoch != a.RecoveryEpoch {
		return operationError(model.ErrorBlocked, nil)
	}
	tx, e := beginA3A4(ctx, s.db)
	if e != nil {
		return e
	}
	defer rollbackA3A4(tx)
	var generation int64
	if e = tx.QueryRowContext(ctx, `SELECT generation FROM agent_instances WHERE owner_id=$1 AND agent_id=$2 AND instance_id=$3 FOR UPDATE`, a.OwnerID, a.AgentID, a.InstanceID).Scan(&generation); e != nil {
		return e
	}
	if generation != a.InstanceGeneration {
		return operationError(model.ErrorAuthorizationChanged, nil)
	}
	var live bool
	if e = tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT FROM attempts WHERE owner_id=$1 AND instance_id=$2 AND instance_generation=$3 AND status IN ('leased','running'))`, a.OwnerID, a.InstanceID, generation).Scan(&live); e != nil {
		return e
	}
	if live {
		return operationError(model.ErrorBlocked, nil)
	}
	if _, e = tx.ExecContext(ctx, `UPDATE physical_slots SET status='free',instance_id=NULL,instance_generation=NULL,attempt_id=NULL,isolation_evidence_ref=$4 WHERE owner_id=$1 AND instance_id=$2 AND instance_generation=$3`, a.OwnerID, a.InstanceID, generation, evidence); e != nil {
		return e
	}
	if _, e = tx.ExecContext(ctx, `UPDATE agent_instances SET generation=generation+1,status='registered' WHERE owner_id=$1 AND instance_id=$2 AND generation=$3`, a.OwnerID, a.InstanceID, generation); e != nil {
		return e
	}
	if e = recordFact(ctx, tx, fact); e != nil {
		return e
	}
	return appendAndCommitRestart(ctx, tx, a, generation, evidence)
}

func appendAndCommitRestart(ctx context.Context, tx *sql.Tx, a A3A4Actor, generation int64, evidence string) error {
	if e := appendA3A4Event(ctx, tx, a.OwnerID, a.WorkflowID, a.OwnerID, a.RecoveryEpoch, "instance.restarted", generation+1, map[string]any{"instance": a.InstanceID, "evidence": evidence}, new([]string)); e != nil {
		return e
	}
	return tx.Commit()
}
