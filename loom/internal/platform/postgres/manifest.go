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
