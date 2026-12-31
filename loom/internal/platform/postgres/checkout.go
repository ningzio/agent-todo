package postgres

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"

	"github.com/ningzio/agent-todo/loom/internal/adapters/gitlocal"
	"github.com/ningzio/agent-todo/loom/model"
)

// SaveCleanBase resolves the repository and expected HEAD from the frozen
// Input, outside any DB transaction. The record remains bound to this Input.
func (s *A3A4Store) SaveCleanBase(ctx context.Context, r ClaimRequest, n int64) error {
	a := r.Actor
	if e := s.revalidateRunning(ctx, a, r.LeaseID, permissionTaskProgress); e != nil {
		return e
	}
	var repo, base, proof, digest string
	if e := s.db.QueryRowContext(ctx, `SELECT coalesce(i.payload#>>'{source,code,repository}',''),coalesce(i.payload#>>'{source,code,commit}',''),coalesce(i.payload#>>'{source,code,evidence}',''),i.digest FROM inputs i JOIN attempts t USING(owner_id,input_id,task_id,generation) JOIN leases l USING(owner_id,task_id,attempt_id)
 WHERE i.owner_id=$1 AND i.task_id=$2 AND t.attempt_id=$3 AND l.lease_id=$4`, a.OwnerID, a.TaskID, r.AttemptID, r.LeaseID).Scan(&repo, &base, &proof, &digest); e != nil {
		return e
	}
	if repo != "" {
		if proof == "" {
			return operationError(model.ErrorBlocked, nil)
		}
		if e := gitlocal.AcceptAt(ctx, repo, base, func() error { return nil }); e != nil {
			return e
		}
	}
	raw, e := json.Marshal(map[string]any{"clean_base": base, "repository": repo, "evidence": proof, "input": digest, "attempt": r.AttemptID})
	if e != nil {
		return e
	}
	_, e = s.checkpointData(ctx, a, r.LeaseID, n, raw)
	return e
}

func verifyCheckpoint(ctx context.Context, tx *sql.Tx, a A3A4Actor, st leaseContext) error {
	var valid bool
	e := tx.QueryRowContext(ctx, `SELECT c.payload->>'input'=i.digest AND c.payload->>'attempt'=$4 AND c.payload->>'clean_base'=coalesce(i.payload#>>'{source,code,commit}','') AND c.payload->>'repository'=coalesce(i.payload#>>'{source,code,repository}','')
 FROM checkpoints c JOIN inputs i USING(owner_id,task_id,generation) WHERE c.owner_id=$1 AND c.task_id=$2 AND c.generation=$3 AND c.input_digest=i.digest ORDER BY checkpoint_no DESC LIMIT 1`, a.OwnerID, a.TaskID, st.taskGeneration, string(st.hint.attemptID)).Scan(&valid)
	if e != nil || !valid {
		return operationError(model.ErrorBlocked, nil)
	}
	return nil
}

func validateDelivery(ctx context.Context, tx *sql.Tx, a A3A4Actor, st leaseContext, payload []byte) error {
	var code struct{ Repository, Base, Head, Ref, Tested string }
	if json.Unmarshal(payload, &code) != nil {
		return operationError(model.ErrorInvalidArgument, nil)
	}
	var repo, base string
	e := tx.QueryRowContext(ctx, "SELECT repository,base_oid FROM task_policies WHERE owner_id=$1 AND task_id=$2", a.OwnerID, a.TaskID).Scan(&repo, &base)
	if e != nil && !errors.Is(e, sql.ErrNoRows) {
		return e
	}
	if code.Tested != "" {
		return operationError(model.ErrorStaleInput, nil)
	}
	if code.Head == "" && code.Ref == "" && code.Repository == "" && code.Base == "" {
		var written bool
		e = tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT FROM effects e JOIN inputs i ON i.owner_id=e.owner_id AND i.digest=e.manifest_digest WHERE i.owner_id=$1 AND i.task_id=$2 AND i.generation=$3 AND e.fence=$4 AND e.recovery_epoch=$5)`, a.OwnerID, a.TaskID, st.taskGeneration, st.hint.fence, a.RecoveryEpoch).Scan(&written)
		if e != nil {
			return e
		}
		if written {
			return operationError(model.ErrorStaleInput, nil)
		}
		return nil
	}
	if repo == "" || repo != code.Repository || base != code.Base {
		return operationError(model.ErrorStaleInput, nil)
	}
	var valid bool
	e = tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT FROM effects e JOIN ref_issues j USING(owner_id,effect_id,target_ref)
 JOIN inputs i ON i.owner_id=e.owner_id AND i.task_id=$2 AND i.generation=$3 AND e.manifest_digest=i.digest
 WHERE e.owner_id=$1 AND e.target_ref=$4 AND e.expected_new_oid=$5 AND e.observed_oid=$5 AND j.repository=$6 AND e.status='confirmed' AND e.fence=$7 AND e.recovery_epoch=$8)`, a.OwnerID, a.TaskID, st.taskGeneration, code.Ref, code.Head, repo, st.hint.fence, a.RecoveryEpoch).Scan(&valid)
	if e != nil {
		return e
	}
	if !valid {
		return operationError(model.ErrorStaleInput, nil)
	}
	return nil
}

// Match the local worktree to the intent before testing or publishing code.
// The transaction then checks the same input, task, lease and effect receipt.
func (s *A3A4Store) verifyCheckout(ctx context.Context, a A3A4Actor, lease model.ID, action string, payload []byte) error {
	var repo, base, proof string
	e := s.db.QueryRowContext(ctx, `SELECT i.payload#>>'{source,code,repository}',i.payload#>>'{source,code,commit}',i.payload#>>'{source,code,evidence}'
 FROM attempts t JOIN inputs i USING(owner_id,task_id,input_id,generation) JOIN leases l USING(owner_id,task_id,attempt_id)
 WHERE t.owner_id=$1 AND t.task_id=$2 AND l.lease_id=$3 AND t.status='running' AND i.payload#>>'{source,code,repository}' IS NOT NULL`, a.OwnerID, a.TaskID, lease).Scan(&repo, &base, &proof)
	if errors.Is(e, sql.ErrNoRows) {
		return nil
	}
	if e != nil {
		return e
	}
	if proof == "" || repo == "" || base == "" {
		return operationError(model.ErrorBlocked, nil)
	}
	if e = s.revalidateRunning(ctx, a, lease, action); e != nil {
		return e
	}
	var delivery struct{ Head, Tested string }
	if json.Unmarshal(payload, &delivery) != nil {
		return operationError(model.ErrorInvalidArgument, nil)
	}
	expected := base
	if delivery.Head != "" {
		expected = delivery.Head
	}
	if delivery.Tested != "" {
		expected = delivery.Tested
	}
	if e = gitlocal.AcceptAt(ctx, repo, expected, func() error { return nil }); e != nil {
		return operationError(model.ErrorStaleInput, nil)
	}
	return nil
}
