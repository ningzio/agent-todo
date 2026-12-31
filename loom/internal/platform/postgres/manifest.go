package postgres

import (
	"context"
	"database/sql"
	"encoding/json"

	"github.com/ningzio/agent-todo/loom/internal/adapters/gitlocal"
	"github.com/ningzio/agent-todo/loom/model"
)

// PlanIntegration serializes replacement on the parent and retains old
// manifests for audit. The host supplies independently revalidated items.
func (s *A3A4Store) PlanIntegration(ctx context.Context, r ClaimRequest, m gitlocal.Manifest) (string, error) {
	if err := m.Validate(); err != nil {
		return "", err
	}
	digest, _, err := digestJSON(m)
	if err != nil {
		return "", err
	}
	a := r.Actor
	err = s.protected(ctx, a, permissionTaskEffect, func(tx *sql.Tx, snap authSnapshot, rev int64) error {
		var domain string
		if e := tx.QueryRowContext(ctx, `SELECT resource_domain FROM agent_instances WHERE owner_id=$1 AND instance_id=$2`, a.OwnerID, a.InstanceID).Scan(&domain); e != nil {
			return e
		}
		st, e := s.lockLeaseContext(ctx, tx, a, r.LeaseID, snap, permissionTaskEffect, domain, new([]string))
		if e != nil {
			return e
		}
		if st.hint.attemptID != r.AttemptID || st.attemptStatus != "running" {
			return operationError(model.ErrorStaleLease, nil)
		}
		var stale bool
		if e = tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT FROM integrations WHERE owner_id=$1 AND parent_task_id=$2 AND (status='committed' OR integration_generation>=$3 OR round_base<>$4 OR (round_id=$5 AND status='superseded' AND NOT EXISTS(SELECT FROM integrations WHERE owner_id=$1 AND parent_task_id=$2 AND round_id=$5 AND status='integrating'))))`, a.OwnerID, a.TaskID, m.Generation, m.Base, m.Round).Scan(&stale); e != nil {
			return e
		}
		if stale {
			return operationError(model.ErrorConflict, nil)
		}
		if _, e = tx.ExecContext(ctx, `UPDATE integrations SET status='superseded' WHERE owner_id=$1 AND parent_task_id=$2 AND status IN ('integrating','tested','promoted','conflict')`, a.OwnerID, a.TaskID); e != nil {
			return e
		}
		if _, e = tx.ExecContext(ctx, `INSERT INTO integrations(owner_id,parent_task_id,round_id,integration_generation,project_id,parent_generation,graph_rev,round_base,manifest_digest,recovery_epoch,status,executor_attempt_id,executor_fence)
 VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,'integrating',$11,$12)`, a.OwnerID, a.TaskID, m.Round, m.Generation, a.ProjectID, st.taskGeneration, rev, m.Base, digest, a.RecoveryEpoch, r.AttemptID, st.hint.fence); e != nil {
			return e
		}
		for i, item := range m.Items {
			deps, e := json.Marshal(item.Requires)
			if e != nil {
				return e
			}
			if _, e = tx.ExecContext(ctx, `INSERT INTO integration_items(owner_id,parent_task_id,round_id,integration_generation,ordinal,task_id,task_generation,result_id,result_version,input_digest,base_oid,head_oid,dependencies,reuse_evidence)
 VALUES($1,$2,$3,$4,$5,$6,1,$7,$8,$9,$10,$11,$12,jsonb_build_object('proof',$13::text))`, a.OwnerID, a.TaskID, m.Round, m.Generation, i, item.Task, item.Result, item.Version, item.Input, item.Base, item.Head, deps, item.Revalidation); e != nil {
				return e
			}
		}
		return nil
	})
	if err != nil {
		return "", err
	}
	return digest, nil
}

// Commit only the active manifest and a complete, continuous receipt chain.
func commitIntegration(ctx context.Context, tx *sql.Tx, a A3A4Actor, st leaseContext, payload []byte) error {
	var exists bool
	if err := tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT FROM integrations WHERE owner_id=$1 AND parent_task_id=$2)`, a.OwnerID, a.TaskID).Scan(&exists); err != nil || !exists {
		return err
	}
	r, err := tx.ExecContext(ctx, `UPDATE integrations i SET status='committed'
 WHERE i.owner_id=$1 AND i.parent_task_id=$2 AND i.parent_generation=$3 AND i.executor_attempt_id=$4 AND i.executor_fence=$5
 AND i.recovery_epoch=$6 AND i.status='integrating' AND i.manifest_digest=$7::jsonb->>'manifest'
 AND i.graph_rev=(SELECT graph_rev FROM workflows WHERE owner_id=$1 AND workflow_id=$8)
 AND EXISTS(SELECT FROM effects e WHERE e.owner_id=i.owner_id AND e.round_id=i.round_id AND e.manifest_digest=i.manifest_digest AND e.execution_generation=i.integration_generation AND e.status='confirmed' AND e.fence=i.executor_fence AND e.recovery_epoch=i.recovery_epoch
 AND e.expected_old_oid=repeat('0',40) AND e.target_ref LIKE 'refs/loom/delivery/%' AND e.target_ref=$7::jsonb->>'ref' AND e.observed_oid=$7::jsonb->>'tested' AND e.expected_new_oid=e.observed_oid)
 AND NOT EXISTS(SELECT FROM integration_items j LEFT JOIN integration_steps s USING(owner_id,parent_task_id,round_id,integration_generation,ordinal)
 LEFT JOIN effects e ON e.owner_id=s.owner_id AND e.effect_id=s.effect_id
 WHERE j.owner_id=i.owner_id AND j.parent_task_id=i.parent_task_id AND j.round_id=i.round_id AND j.integration_generation=i.integration_generation
 AND (s.status IS DISTINCT FROM 'confirmed' OR e.status IS DISTINCT FROM 'confirmed' OR e.manifest_digest IS DISTINCT FROM i.manifest_digest OR e.observed_oid IS DISTINCT FROM s.integrated_oid OR s.source_head_oid IS DISTINCT FROM j.head_oid OR s.expected_old_oid IS DISTINCT FROM
 CASE WHEN j.ordinal=0 THEN i.round_base ELSE (SELECT p.integrated_oid FROM integration_steps p WHERE p.owner_id=j.owner_id AND p.parent_task_id=j.parent_task_id AND p.round_id=j.round_id AND p.integration_generation=j.integration_generation AND p.ordinal=j.ordinal-1) END))
 AND (SELECT integrated_oid FROM integration_steps s WHERE s.owner_id=i.owner_id AND s.parent_task_id=i.parent_task_id AND s.round_id=i.round_id AND s.integration_generation=i.integration_generation ORDER BY ordinal DESC LIMIT 1)=$7::jsonb->>'tested'`, a.OwnerID, a.TaskID, st.taskGeneration, st.hint.attemptID, st.hint.fence, a.RecoveryEpoch, payload, a.WorkflowID)
	if err != nil {
		return err
	}
	if requireOneRow(r, "current integration") != nil {
		return operationError(model.ErrorStaleInput, nil)
	}
	return nil
}
