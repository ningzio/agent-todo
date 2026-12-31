package postgres

import (
	"context"
	"database/sql"
	"encoding/json"
	"time"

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
	var deadline time.Time
	err = s.protectedUntil(ctx, a, permissionTaskEffect, &deadline, func(tx *sql.Tx, snap authSnapshot, rev int64) error {
		var domain string
		if e := tx.QueryRowContext(ctx, `SELECT resource_domain FROM agent_instances WHERE owner_id=$1 AND instance_id=$2`, a.OwnerID, a.InstanceID).Scan(&domain); e != nil {
			return e
		}
		st, e := s.lockLeaseContext(ctx, tx, a, r.LeaseID, snap, permissionTaskEffect, domain, new([]string))
		if e != nil {
			return e
		}
		deadline = st.leaseExpiresAt
		if st.hint.attemptID != r.AttemptID || st.attemptStatus != "running" {
			return operationError(model.ErrorStaleLease, nil)
		}
		if e = orderInvalidation(ctx, tx, a.OwnerID); e != nil {
			return e
		}
		list, _, _, e := acceptedList(ctx, tx, a, r.AttemptID)
		if e != nil {
			return e
		}
		if e = checkItems(list, m); e != nil {
			return e
		}
		var valid bool
		if e = tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT FROM task_policies WHERE owner_id=$1 AND task_id=$2 AND base_oid=$3 AND repository<>'') AND NOT EXISTS(SELECT FROM integrations WHERE owner_id=$1 AND parent_task_id=$2 AND round_id=$4 AND integration_generation>=$5)`, a.OwnerID, a.TaskID, m.Base, m.Round, m.Generation).Scan(&valid); e != nil {
			return e
		}
		if !valid {
			return operationError(model.ErrorConflict, nil)
		}
		if _, e = tx.ExecContext(ctx, "UPDATE child_acceptances SET manifest_digest=$3 WHERE owner_id=$1 AND attempt_id=$2", a.OwnerID, r.AttemptID, digest); e != nil {
			return e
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
 VALUES($1,$2,$3,$4,$5,$6,(SELECT generation FROM tasks WHERE owner_id=$1 AND task_id=$6),$7,$8,$9,$10,$11,$12,jsonb_build_object('proof',$13::text))`, a.OwnerID, a.TaskID, m.Round, m.Generation, i, item.Task, item.Result, item.Version, item.Input, item.Base, item.Head, deps, item.Revalidation); e != nil {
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
	list, digest, manifest, err := acceptedList(ctx, tx, a, st.hint.attemptID)
	if err != nil {
		return err
	}
	var parent bool
	if err = tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT FROM child_rounds WHERE owner_id=$1 AND parent_task_id=$2)`, a.OwnerID, a.TaskID).Scan(&parent); err != nil {
		return err
	}
	if !parent {
		return validateDelivery(ctx, tx, a, st, payload)
	}
	var result struct{ Acceptance, Manifest, Head, Tested, Ref string }
	if list == nil || json.Unmarshal(payload, &result) != nil || result.Acceptance != digest || result.Manifest != manifest || result.Head != "" {
		return operationError(model.ErrorStaleInput, nil)
	}
	writes := false
	for _, x := range list.Items {
		writes = writes || x.Head != ""
	}
	if !writes && manifest == "" && result.Tested == "" && result.Ref == "" {
		return nil
	}
	if manifest == "" {
		return operationError(model.ErrorStaleInput, nil)
	}
	r, err := tx.ExecContext(ctx, `UPDATE integrations i SET status='committed'
 WHERE i.owner_id=$1 AND i.parent_task_id=$2 AND i.parent_generation=$3 AND i.executor_attempt_id=$4 AND i.executor_fence=$5
 AND EXISTS(SELECT FROM integration_steps final WHERE final.owner_id=i.owner_id AND final.parent_task_id=i.parent_task_id AND final.round_id=i.round_id AND final.integration_generation=i.integration_generation AND final.integrated_oid=$7::jsonb->>'tested' AND final.receipt->>'manifest'=i.manifest_digest AND final.receipt->>'test'<>'' AND final.ordinal=(SELECT max(ordinal) FROM integration_items WHERE owner_id=i.owner_id AND round_id=i.round_id AND integration_generation=i.integration_generation))
 AND i.round_id=$9 AND i.recovery_epoch=$6 AND i.status='promoted' AND i.manifest_digest=$7::jsonb->>'manifest'
 AND i.graph_rev=(SELECT graph_rev FROM workflows WHERE owner_id=$1 AND workflow_id=$8)
 AND EXISTS(SELECT FROM effects e WHERE e.owner_id=i.owner_id AND e.round_id=i.round_id AND e.manifest_digest=i.manifest_digest AND e.execution_generation=i.integration_generation AND e.status='confirmed' AND e.fence=i.executor_fence AND e.recovery_epoch=i.recovery_epoch
 AND e.expected_old_oid=repeat('0',40) AND e.target_ref LIKE 'refs/loom/delivery/%' AND e.target_ref=$7::jsonb->>'ref' AND e.observed_oid=$7::jsonb->>'tested' AND e.expected_new_oid=e.observed_oid)
 AND NOT EXISTS(SELECT FROM integration_items j LEFT JOIN integration_steps s USING(owner_id,parent_task_id,round_id,integration_generation,ordinal)
 LEFT JOIN effects e ON e.owner_id=s.owner_id AND e.effect_id=s.effect_id
 WHERE j.owner_id=i.owner_id AND j.parent_task_id=i.parent_task_id AND j.round_id=i.round_id AND j.integration_generation=i.integration_generation
 AND (s.status IS DISTINCT FROM 'confirmed' OR e.status IS DISTINCT FROM 'confirmed' OR e.manifest_digest IS DISTINCT FROM i.manifest_digest OR e.observed_oid IS DISTINCT FROM s.integrated_oid OR s.source_head_oid IS DISTINCT FROM j.head_oid OR s.expected_old_oid IS DISTINCT FROM
 CASE WHEN j.ordinal=0 THEN i.round_base ELSE (SELECT p.integrated_oid FROM integration_steps p WHERE p.owner_id=j.owner_id AND p.parent_task_id=j.parent_task_id AND p.round_id=j.round_id AND p.integration_generation=j.integration_generation AND p.ordinal=j.ordinal-1) END))
 AND (SELECT integrated_oid FROM integration_steps s WHERE s.owner_id=i.owner_id AND s.parent_task_id=i.parent_task_id AND s.round_id=i.round_id AND s.integration_generation=i.integration_generation ORDER BY ordinal DESC LIMIT 1)=$7::jsonb->>'tested'`, a.OwnerID, a.TaskID, st.taskGeneration, st.hint.attemptID, st.hint.fence, a.RecoveryEpoch, payload, a.WorkflowID, list.Round)
	if err != nil {
		return err
	}
	if requireOneRow(r, "current integration") != nil {
		return operationError(model.ErrorStaleInput, nil)
	}
	return nil
}

// TestCandidate records a host-verified acceptance against the last step only.
// The exact terminal OID and evidence are immutable once delivery starts.
func (s *A3A4Store) TestCandidate(ctx context.Context, a A3A4Actor, x GitIntent, evidence string) error {
	if evidence == "" {
		return operationError(model.ErrorBlocked, nil)
	}
	raw, err := json.Marshal(map[string]string{"tested": x.Next})
	if err != nil {
		return err
	}
	if err = s.verifyCheckout(ctx, a, x.Lease, permissionTaskEffect, raw); err != nil {
		return err
	}
	var deadline time.Time
	return s.protectedUntil(ctx, a, permissionTaskEffect, &deadline, func(tx *sql.Tx, snap authSnapshot, rev int64) error {
		var domain string
		if e := tx.QueryRowContext(ctx, "SELECT resource_domain FROM agent_instances WHERE owner_id=$1 AND instance_id=$2", a.OwnerID, a.InstanceID).Scan(&domain); e != nil {
			return e
		}
		st, e := s.lockLeaseContext(ctx, tx, a, x.Lease, snap, permissionTaskEffect, domain, new([]string))
		if e != nil {
			return e
		}
		deadline = st.leaseExpiresAt
		if st.attemptStatus != "running" || st.hint.fence != x.Fence {
			return operationError(model.ErrorStaleLease, nil)
		}
		r, e := tx.ExecContext(ctx, `WITH tested AS (
 UPDATE integration_steps s SET receipt=receipt||jsonb_build_object('test',$7::text,'manifest',$5::text)
 WHERE s.owner_id=$1 AND s.parent_task_id=$2 AND s.round_id=$3 AND s.integration_generation=$4 AND s.integrated_oid=$6 AND s.status='confirmed'
 AND s.ordinal=(SELECT max(ordinal) FROM integration_items WHERE owner_id=$1 AND parent_task_id=$2 AND round_id=$3 AND integration_generation=$4)
 RETURNING s.integrated_oid)
 UPDATE integrations SET status='tested' WHERE owner_id=$1 AND parent_task_id=$2 AND round_id=$3 AND integration_generation=$4 AND manifest_digest=$5 AND status='integrating' AND graph_rev=$8 AND executor_attempt_id=$9 AND executor_fence=$10 AND recovery_epoch=$11 AND EXISTS(SELECT FROM tested)`, a.OwnerID, a.TaskID, x.Round, x.Generation, x.Manifest, x.Next, evidence, rev, st.hint.attemptID, x.Fence, a.RecoveryEpoch)
		if e != nil {
			return e
		}
		return requireOneRow(r, "candidate test")
	})
}

func recordGitStep(ctx context.Context, tx *sql.Tx, a A3A4Actor, x GitIntent) error {
	r, e := tx.ExecContext(ctx, `INSERT INTO integration_steps(owner_id,parent_task_id,round_id,integration_generation,ordinal,step_no,expected_old_oid,source_head_oid,integrated_oid,effect_id,status,receipt)
 SELECT j.owner_id,j.parent_task_id,j.round_id,j.integration_generation,j.ordinal,1,$5,j.head_oid,$6,$7,'confirmed',jsonb_build_object('oid',$6::text)
 FROM integration_items j JOIN integrations i USING(owner_id,parent_task_id,round_id,integration_generation)
 WHERE j.owner_id=$1 AND j.parent_task_id=$2 AND j.round_id=$3 AND j.integration_generation=$4 AND i.status='integrating'
 AND j.ordinal=(SELECT count(*) FROM integration_steps WHERE owner_id=$1 AND parent_task_id=$2 AND round_id=$3 AND integration_generation=$4)
 AND $5=coalesce((SELECT integrated_oid FROM integration_steps WHERE owner_id=$1 AND parent_task_id=$2 AND round_id=$3 AND integration_generation=$4 ORDER BY ordinal DESC LIMIT 1),i.round_base)`, a.OwnerID, a.TaskID, x.Round, x.Generation, x.Old, x.Next, x.ID)
	if e != nil {
		return e
	}
	return requireOneRow(r, "integration step")
}
