package postgres

import (
	"context"
	"database/sql"
	"encoding/json"
	"time"

	"github.com/ningzio/agent-todo/loom/model"
)

// Captured in the claim transaction; compare this exact projection again on
// success. Feedback remains data, separate from the selected checkout.
func inputSource(ctx context.Context, tx *sql.Tx, a A3A4Actor) (json.RawMessage, error) {
	if err := currentInputs(ctx, tx, a); err != nil {
		return nil, err
	}
	var raw []byte
	err := tx.QueryRowContext(ctx, `SELECT jsonb_build_object('code',(SELECT jsonb_build_object('repository',p.repository,'commit',p.base_oid,'evidence',p.evidence) FROM task_policies p WHERE p.owner_id=t.owner_id AND p.task_id=t.task_id AND p.repository<>''),'brief',d.brief,'acceptance',d.acceptance,'budget',d.budget,'requirements',d.capability_requirements,'feedback',to_jsonb(r),
 'dependencies',coalesce((SELECT jsonb_agg(jsonb_build_array(b.edge_id,b.result_id,b.result_version,b.result_digest,b.binding_status) ORDER BY b.edge_id)
 FROM input_bindings b WHERE b.owner_id=t.owner_id AND b.task_id=t.task_id AND b.generation=t.generation),'[]'))
 FROM tasks t JOIN task_defs d USING(owner_id,task_id,definition_rev)
 LEFT JOIN rework_requests r USING(owner_id,task_id,generation)
 WHERE t.owner_id=$1 AND t.task_id=$2 AND t.workflow_id=$3`, a.OwnerID, a.TaskID, a.WorkflowID).Scan(&raw)
	return raw, err
}

func (s *A3A4Store) Rework(ctx context.Context, a A3A4Actor, rejected model.ID, version int64, reason, acceptance string) error {
	return s.requestRework(ctx, a, ChildTarget{}, rejected, version, reason, acceptance)
}

type ChildTarget struct {
	Task, Round                     model.ID
	ParentGeneration, GraphRevision int64
}

// ReworkChild uses the parent's current management grant. It never borrows
// a suspended lease or delegates control of the parent to a child author.
func (s *A3A4Store) ReworkChild(ctx context.Context, a A3A4Actor, target ChildTarget, rejected model.ID, version int64, reason, acceptance string) error {
	if target.Task == "" || target.Round == "" || target.ParentGeneration < 1 || target.GraphRevision < 1 {
		return operationError(model.ErrorInvalidArgument, nil)
	}
	return s.requestRework(ctx, a, target, rejected, version, reason, acceptance)
}

func (s *A3A4Store) requestRework(ctx context.Context, principal A3A4Actor, target ChildTarget, rejected model.ID, version int64, reason, acceptance string) error {
	if reason == "" || acceptance == "" || version < 1 {
		return operationError(model.ErrorInvalidArgument, nil)
	}
	return s.protected(ctx, principal, "task.rework", func(tx *sql.Tx, _ authSnapshot, rev int64) error {
		a := principal
		var valid bool
		if target.Task != "" {
			if rev != target.GraphRevision {
				return operationError(model.ErrorStaleInput, nil)
			}
			if err := tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT FROM tasks p JOIN tasks c ON c.owner_id=p.owner_id AND c.parent_task_id=p.task_id AND c.round_id=p.round_id AND c.workflow_id=p.workflow_id
 WHERE p.owner_id=$1 AND p.task_id=$2 AND p.workflow_id=$3 AND p.generation=$4 AND p.round_id=$5 AND c.task_id=$6 AND p.status IN ('running','waiting_children','ready'))`, a.OwnerID, a.TaskID, a.WorkflowID, target.ParentGeneration, target.Round, target.Task).Scan(&valid); err != nil {
				return err
			}
			a.TaskID = target.Task
		} else if err := tx.QueryRowContext(ctx, `SELECT parent_task_id IS NULL FROM tasks WHERE owner_id=$1 AND task_id=$2 AND workflow_id=$3`, a.OwnerID, a.TaskID, a.WorkflowID).Scan(&valid); err != nil {
			return err
		}
		if !valid {
			return operationError(model.ErrorPermissionDenied, nil)
		}
		var generation int64
		e := tx.QueryRowContext(ctx, `UPDATE tasks t SET generation=generation+1,status='waiting',current_dispatch_id=NULL,current_dispatch_generation=NULL,current_result_id=NULL,execution_failure_count=0 WHERE owner_id=$1 AND task_id=$2 AND workflow_id=$3 AND status IN ('succeeded','failed') AND active_lease_id IS NULL AND current_result_id=$4 AND EXISTS(SELECT FROM results WHERE owner_id=$1 AND task_id=$2 AND result_id=$4 AND version=$5) RETURNING generation`, a.OwnerID, a.TaskID, a.WorkflowID, rejected, version).Scan(&generation)
		if e != nil {
			return e
		}
		if _, e = tx.ExecContext(ctx, `UPDATE workflows SET status='running',updated_at=now() WHERE owner_id=$1 AND workflow_id=$2 AND status IN ('succeeded','failed')`, a.OwnerID, a.WorkflowID); e != nil {
			return e
		}
		s.checkpoint("rework_status", nil)
		if _, e = tx.ExecContext(ctx, `INSERT INTO rework_requests(owner_id,task_id,generation,rejected_result_id,reason,acceptance,authorization_source) VALUES($1,$2,$3,$4,$5,jsonb_build_object('criteria',$6::text),$7)`, a.OwnerID, a.TaskID, generation, rejected, reason, acceptance, string(a.GrantID)); e != nil {
			return e
		}
		if _, e = tx.ExecContext(ctx, `UPDATE input_bindings SET binding_status='invalidated' WHERE owner_id=$1 AND result_id=$2 AND result_version=$3`, a.OwnerID, rejected, version); e != nil {
			return e
		}
		if e = invalidateDownstream(ctx, tx, a); e != nil {
			return e
		}
		if e = resetParent(ctx, tx, a); e != nil {
			return e
		}
		if e = refreshDependents(ctx, tx, a); e != nil {
			return e
		}
		return appendA3A4Event(ctx, tx, a.OwnerID, a.WorkflowID, a.AgentID, a.RecoveryEpoch, "task.rework", generation, map[string]any{"task_id": a.TaskID, "rejected": rejected, "cancel_previous": true}, new([]string))
	})
}

func (s *A3A4Store) Checkpoint(ctx context.Context, a A3A4Actor, lease model.ID, number int64, data json.RawMessage) (json.RawMessage, error) {
	if data != nil {
		var fields map[string]json.RawMessage
		if json.Unmarshal(data, &fields) != nil || fields["clean_base"] != nil {
			return nil, operationError(model.ErrorInvalidArgument, nil)
		}
	}
	return s.checkpointData(ctx, a, lease, number, data)
}

func (s *A3A4Store) checkpointData(ctx context.Context, a A3A4Actor, lease model.ID, number int64, data json.RawMessage) (json.RawMessage, error) {
	var raw []byte
	var deadline time.Time
	err := s.protectedUntil(ctx, a, permissionTaskProgress, &deadline, func(tx *sql.Tx, snap authSnapshot, _ int64) error {
		var domain string
		if e := tx.QueryRowContext(ctx, "SELECT resource_domain FROM agent_instances WHERE owner_id=$1 AND instance_id=$2", a.OwnerID, a.InstanceID).Scan(&domain); e != nil {
			return e
		}
		st, e := s.lockLeaseContext(ctx, tx, a, lease, snap, permissionTaskProgress, domain, new([]string))
		if e != nil {
			return e
		}
		deadline = st.leaseExpiresAt
		if st.attemptStatus != "running" {
			return operationError(model.ErrorStaleLease, nil)
		}
		if data != nil {
			if number < 1 || !json.Valid(data) {
				return operationError(model.ErrorInvalidArgument, nil)
			}
			r, e := tx.ExecContext(ctx, `INSERT INTO checkpoints(owner_id,task_id,generation,checkpoint_no,input_digest,payload) SELECT owner_id,task_id,generation,$4,digest,$5 FROM inputs WHERE owner_id=$1 AND task_id=$2 AND generation=$3 AND $4=(SELECT coalesce(max(checkpoint_no),0)+1 FROM checkpoints WHERE owner_id=$1 AND task_id=$2 AND generation=$3)`, a.OwnerID, a.TaskID, st.taskGeneration, number, []byte(data))
			if e != nil {
				return e
			}
			if e = requireOneRow(r, "checkpoint"); e != nil {
				return e
			}
		}
		return tx.QueryRowContext(ctx, `SELECT c.payload FROM checkpoints c JOIN inputs i USING(owner_id,task_id,generation) WHERE c.owner_id=$1 AND c.task_id=$2 AND c.generation=$3 AND c.input_digest=i.digest ORDER BY checkpoint_no DESC LIMIT 1`, a.OwnerID, a.TaskID, st.taskGeneration).Scan(&raw)
	})
	if err != nil {
		return nil, err
	}
	return raw, nil
}
