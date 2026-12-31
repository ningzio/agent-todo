package postgres

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"time"

	"github.com/ningzio/agent-todo/loom/internal/adapters/gitlocal"

	"github.com/ningzio/agent-todo/loom/model"
)

type RefWriter interface {
	Repository() string
	Read(context.Context, string) (string, error)
	CAS(context.Context, string, string, string) error
}
type GitIntent struct {
	ID, Round, Lease                     model.ID
	Generation, Fence                    int64
	Manifest, Ref, Old, Next, Repository string
	GraphRevision                        int64
}

// ApplyRef requires the current manifest from the trusted scheduler on every
// invocation. A previous in-flight call may have succeeded without a receipt.
func (s *A3A4Store) ApplyRef(ctx context.Context, a A3A4Actor, x GitIntent, w RefWriter) error {
	if w == nil || x.Repository == "" || x.Repository != w.Repository() || x.Manifest == "" || x.Generation <= 0 || x.Fence <= 0 || x.Next == x.Old {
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
	issued := false
	gate := func(ctx context.Context, phase string) error {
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
			if rev != x.GraphRevision {
				return operationError(model.ErrorStaleInput, nil)
			}
			var repo, input, round string
			if e = tx.QueryRowContext(ctx, `SELECT p.repository,i.digest,coalesce(t.round_id,t.task_id)::text FROM task_policies p JOIN tasks t USING(owner_id,task_id) JOIN inputs i USING(owner_id,task_id,generation)
 WHERE t.owner_id=$1 AND t.task_id=$2 AND i.payload#>>'{source,code,repository}'=p.repository AND i.payload#>>'{source,code,commit}'=p.base_oid AND p.evidence<>''`, a.OwnerID, a.TaskID).Scan(&repo, &input, &round); e != nil {
				return e
			}
			if repo != x.Repository || round != string(x.Round) {
				return operationError(model.ErrorPermissionDenied, nil)
			}
			if e = currentInputs(ctx, tx, a); e != nil {
				return e
			}
			candidate := x.Ref == PrivateRef("candidate", a, x.Round, x.Generation, "")
			delivery := x.Ref == PrivateRef("delivery", a, x.Round, x.Generation, "")
			if candidate || delivery {
				_, _, digest, err := acceptedList(ctx, tx, a, st.hint.attemptID)
				if err != nil {
					return err
				}
				if digest != x.Manifest || delivery && x.Old != gitlocal.Absent {
					return operationError(model.ErrorStaleInput, nil)
				}
				var valid bool
				e = tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT FROM integrations i WHERE owner_id=$1 AND parent_task_id=$2 AND manifest_digest=$3 AND round_id=$4 AND integration_generation=$5 AND executor_attempt_id=$6 AND executor_fence=$7 AND recovery_epoch=$8 AND graph_rev=$9 AND
 ((NOT $10 AND status='integrating' AND
 (($12=repeat('0',40) AND $11=round_base) OR ($12<>repeat('0',40) AND $12=coalesce((SELECT integrated_oid FROM integration_steps WHERE owner_id=$1 AND parent_task_id=$2 AND round_id=$4 AND integration_generation=$5 ORDER BY ordinal DESC LIMIT 1),round_base)
 AND EXISTS(SELECT FROM integration_items j WHERE j.owner_id=$1 AND j.round_id=$4 AND j.integration_generation=$5 AND j.ordinal=(SELECT count(*) FROM integration_steps WHERE owner_id=$1 AND round_id=$4 AND integration_generation=$5)))))
 OR ($10 AND status IN ('tested','promoted') AND EXISTS(SELECT FROM integration_steps s WHERE s.owner_id=$1 AND s.parent_task_id=$2 AND s.round_id=$4 AND s.integration_generation=$5 AND s.integrated_oid=$11 AND s.receipt->>'manifest'=$3 AND s.receipt->>'test'<>''))))`, a.OwnerID, a.TaskID, x.Manifest, x.Round, x.Generation, st.hint.attemptID, x.Fence, a.RecoveryEpoch, rev, delivery, x.Next, x.Old).Scan(&valid)
				if e != nil {
					return e
				}
				if !valid {
					return operationError(model.ErrorStaleInput, nil)
				}
			} else if x.Ref != PrivateRef("child", a, x.Round, x.Generation, st.hint.attemptID) || x.Generation != st.taskGeneration || input != x.Manifest {
				return operationError(model.ErrorPermissionDenied, nil)
			}
			var state string
			e = tx.QueryRowContext(ctx, `SELECT status,issued_at IS NOT NULL FROM effects JOIN ref_issues USING(owner_id,effect_id,target_ref,expected_old_oid) WHERE owner_id=$1 AND effect_id=$2 AND idempotency_key=$3 AND recovery_epoch=$4 FOR UPDATE`, a.OwnerID, x.ID, key, a.RecoveryEpoch).Scan(&state, &issued)
			if errors.Is(e, sql.ErrNoRows) && phase == "prepare" {
				var busy bool
				e = tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM effects WHERE target_ref=$1 AND status<>'confirmed' OR owner_id=$2 AND effect_id=$3)`, x.Ref, a.OwnerID, x.ID).Scan(&busy)
				if e != nil {
					return e
				}
				if busy {
					return operationError(model.ErrorBlocked, nil)
				}
				if _, e = tx.ExecContext(ctx, `INSERT INTO ref_issues(owner_id,effect_id,repository,target_ref,expected_old_oid) VALUES($1,$2,$3,$4,$5)`, a.OwnerID, x.ID, repo, x.Ref, x.Old); e != nil {
					return e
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
			if phase == "issue" {
				if issued {
					return operationError(model.ErrorBlocked, nil)
				}
				if _, e = tx.ExecContext(ctx, `SELECT pg_advisory_lock_shared(hashtextextended($1,843))`, string(a.OwnerID)); e != nil {
					return e
				}
				r, e := tx.ExecContext(ctx, `UPDATE ref_issues SET issued_at=clock_timestamp() WHERE owner_id=$1 AND effect_id=$2 AND issued_at IS NULL`, a.OwnerID, x.ID)
				if e != nil {
					return e
				}
				return requireOneRow(r, "single issue")
			}
			if phase == "confirm" {
				if !issued {
					return operationError(model.ErrorBlocked, nil)
				}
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
	if err = gate(ctx, "prepare"); err != nil || confirmed {
		return err
	}
	observed, err := w.Read(ctx, x.Ref)
	if err != nil {
		return err
	}
	switch observed {
	case x.Old:
		// An issued request with unknown outcome never auto-retries. Recovery
		// can only observe it. A fresh issue requires a new authority and ref.
		if issued {
			return operationError(model.ErrorBlocked, nil)
		}
		err = s.dispatch(ctx, a, x, func(bound context.Context) error {
			if e := gate(bound, "issue"); e != nil || confirmed {
				return e
			}
			return w.CAS(ctx, x.Ref, x.Old, x.Next)
		})
		if err != nil {
			return err
		}
	case x.Next:
		if !issued {
			return operationError(model.ErrorBlocked, nil)
		}
	default:
		return errors.New("drift")
	}
	if err = s.register(ctx, a.OwnerID, a.RecoveryEpoch, "observed", string(x.ID), x); err != nil {
		return err
	}
	return gate(ctx, "confirm")
}

func PrivateRef(role string, a A3A4Actor, round model.ID, generation int64, attempt model.ID) string {
	ref := fmt.Sprintf("refs/loom/%s/%s/%s/%s/%s/%s/%d", role, a.OwnerID, a.ProjectID, a.RecoveryEpoch, a.TaskID, round, generation)
	if role == "child" {
		ref += "/" + string(attempt)
	}
	return ref
}

type issueConnection struct{}

// Keep the session guard across the transaction commit and local CAS. No Git
// I/O runs under a SQL transaction. Never pool a session with an unsure lock.
func (s *A3A4Store) dispatch(ctx context.Context, a A3A4Actor, x GitIntent, issue func(context.Context) error) error {
	if err := s.preflight(a, permissionTaskEffect); err != nil {
		return err
	}
	s.checkpoint("issue_preflight", nil)
	release, err := s.journal.admit(a)
	if err != nil {
		return err
	}
	defer release()
	owner := a.OwnerID
	if err = s.register(ctx, owner, a.RecoveryEpoch, "issue", string(x.ID), x); err != nil {
		return err
	}
	conn, err := s.db.Conn(ctx)
	if err != nil {
		return err
	}
	defer func() {
		cleanup, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		if _, e := conn.ExecContext(cleanup, "SELECT pg_advisory_unlock_shared(hashtextextended($1,843))", string(owner)); e != nil {
			_ = conn.Raw(func(any) error { return driver.ErrBadConn })
		}
		_ = conn.Close()
	}()
	return issue(context.WithValue(ctx, issueConnection{}, conn))
}

func orderInvalidation(ctx context.Context, tx *sql.Tx, owner model.ID) error {
	_, err := tx.ExecContext(ctx, "SELECT pg_advisory_xact_lock(hashtextextended($1,843))", string(owner))
	return err
}
