package postgres

import (
	"context"
	"database/sql"
	"errors"
	"strings"
	"time"

	"github.com/ningzio/agent-todo/loom/internal/adapters/gitlocal"

	"github.com/ningzio/agent-todo/loom/model"
)

type RefWriter interface {
	Read(context.Context, string) (string, error)
	CAS(context.Context, string, string, string) error
}
type GitIntent struct {
	ID, Round, Lease         model.ID
	Generation, Fence        int64
	Manifest, Ref, Old, Next string
}

// ApplyRef requires the current manifest from the trusted scheduler on every
// invocation. A previous in-flight call may have succeeded without a receipt.
func (s *A3A4Store) ApplyRef(ctx context.Context, a A3A4Actor, x GitIntent, w RefWriter, quiescent bool) error {
	if x.Manifest == "" || x.Generation <= 0 || x.Fence <= 0 || x.Next == x.Old {
		return operationError(model.ErrorInvalidArgument, nil)
	}
	key, _, err := digestJSON(struct {
		Actor, Task model.ID
		Intent      GitIntent
	}{a.AgentID, a.TaskID, x})
	if err != nil {
		return err
	}
	confirmed := false
	gate := func(confirm bool) error {
		var deadline time.Time
		return s.protectedUntil(ctx, a, permissionTaskEffect, &deadline, func(tx *sql.Tx, snap authSnapshot, rev int64) error {
			var domain string
			if e := tx.QueryRowContext(ctx, `SELECT resource_domain FROM agent_instances WHERE owner_id=$1 AND instance_id=$2`, a.OwnerID, a.InstanceID).Scan(&domain); e != nil {
				return e
			}
			st, e := s.lockLeaseContext(ctx, tx, a, x.Lease, snap, permissionTaskEffect, domain, new([]string))
			if e != nil {
				return e
			}
			deadline = st.leaseExpiresAt
			if st.hint.fence != x.Fence || st.attemptStatus != "running" {
				return operationError(model.ErrorStaleLease, nil)
			}
			if _, e = tx.ExecContext(ctx, "SELECT pg_advisory_xact_lock(hashtextextended($1,0))", x.Ref); e != nil {
				return e
			}
			candidate := strings.HasPrefix(x.Ref, "refs/loom/candidate/")
			delivery := strings.HasPrefix(x.Ref, "refs/loom/delivery/")
			if candidate || delivery {
				var valid bool
				e = tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT FROM integrations i WHERE owner_id=$1 AND parent_task_id=$2 AND manifest_digest=$3 AND round_id=$4 AND integration_generation=$5 AND executor_attempt_id=$6 AND executor_fence=$7 AND recovery_epoch=$8 AND graph_rev=$9 AND
 ((NOT $10 AND status='integrating') OR ($10 AND status IN ('tested','promoted') AND EXISTS(SELECT FROM integration_steps s WHERE s.owner_id=$1 AND s.parent_task_id=$2 AND s.round_id=$4 AND s.integration_generation=$5 AND s.integrated_oid=$11 AND s.receipt->>'manifest'=$3 AND s.receipt->>'test'<>''))))`, a.OwnerID, a.TaskID, x.Manifest, x.Round, x.Generation, st.hint.attemptID, x.Fence, a.RecoveryEpoch, rev, delivery, x.Next).Scan(&valid)
				if e != nil {
					return e
				}
				if !valid {
					return operationError(model.ErrorStaleInput, nil)
				}
			} else if x.Ref != "refs/loom/child/"+string(st.hint.attemptID) || x.Generation != st.taskGeneration {
				return operationError(model.ErrorPermissionDenied, nil)
			}
			var state string
			e = tx.QueryRowContext(ctx, `SELECT status FROM effects WHERE owner_id=$1 AND effect_id=$2 AND idempotency_key=$3 AND recovery_epoch=$4 FOR UPDATE`, a.OwnerID, x.ID, key, a.RecoveryEpoch).Scan(&state)
			if errors.Is(e, sql.ErrNoRows) && !confirm {
				var busy bool
				e = tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM effects WHERE target_ref=$1 AND status<>'confirmed' OR owner_id=$2 AND effect_id=$3)`, x.Ref, a.OwnerID, x.ID).Scan(&busy)
				if e != nil {
					return e
				}
				if busy {
					return operationError(model.ErrorBlocked, nil)
				}
				_, e = tx.ExecContext(ctx, `INSERT INTO effects(owner_id,effect_id,effect_type,target_ref,idempotency_key,execution_generation,expected_old_oid,expected_new_oid,recovery_epoch,fence,round_id,manifest_digest,status)
 VALUES($1,$2,'git',$3,$4,$5,$6,$7,$8,$9,$10,$11,'in_flight')`, a.OwnerID, x.ID, x.Ref, key, x.Generation, x.Old, x.Next, a.RecoveryEpoch, x.Fence, x.Round, x.Manifest)
				return e
			}
			if e != nil {
				return e
			}
			if state == "confirmed" {
				confirmed = true
				return nil
			}
			if state != "in_flight" {
				return operationError(model.ErrorBlocked, nil)
			}
			if confirm {
				_, e = tx.ExecContext(ctx, `UPDATE effects SET status='confirmed',observed_oid=expected_new_oid,evidence_ref=$3 WHERE owner_id=$1 AND effect_id=$2`, a.OwnerID, x.ID, x.Ref)
				if e != nil {
					return e
				}
				if candidate && x.Old != gitlocal.Absent {
					return recordGitStep(ctx, tx, a, x)
				}
				if delivery {
					r, err := tx.ExecContext(ctx, `UPDATE integrations SET status='promoted' WHERE owner_id=$1 AND parent_task_id=$2 AND manifest_digest=$3 AND status='tested'`, a.OwnerID, a.TaskID, x.Manifest)
					if err != nil {
						return err
					}
					return requireOneRow(r, "delivery receipt")
				}
				return nil
			}
			return nil
		})
	}
	if err = gate(false); err != nil || confirmed {
		return err
	}
	observed, err := w.Read(ctx, x.Ref)
	if err != nil {
		return err
	}
	switch observed {
	case x.Old:
		if !quiescent {
			return operationError(model.ErrorBlocked, nil)
		}
		if err = w.CAS(ctx, x.Ref, x.Old, x.Next); err != nil {
			return err
		}
	case x.Next:
	default:
		return errors.New("drift")
	}
	return gate(true)
}
