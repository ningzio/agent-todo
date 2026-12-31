package postgres

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"github.com/ningzio/agent-todo/loom/model"
)

// protected serializes commands for one authenticated session. No external I/O
// runs inside the callback. Values may only escape after the final clock check.
func (s *A3A4Store) protected(ctx context.Context, a A3A4Actor, action string, fn func(*sql.Tx, authSnapshot, int64) error) error {
	return s.protectedUntil(ctx, a, action, nil, fn)
}

func (s *A3A4Store) protectedUntil(ctx context.Context, a A3A4Actor, action string, deadline *time.Time, fn func(*sql.Tx, authSnapshot, int64) error) error {
	if err := s.preflight(a, action); err != nil {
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
	snap, err := s.authorize(ctx, tx, a, action)
	if err != nil {
		return err
	}
	project, status, rev, err := lockWorkflow(ctx, tx, a.OwnerID, a.WorkflowID, &trace)
	if err != nil {
		return err
	}
	if project != a.ProjectID || status != "running" && status != "open" {
		return operationError(model.ErrorAuthorizationChanged, nil)
	}
	if _, _, err = lockAgentAndInstance(ctx, tx, a, &trace); err != nil {
		return err
	}
	if err = fn(tx, snap, rev); err != nil {
		return err
	}
	if action == "assignment.read" {
		// Do not persist even an optional guard initialized by a pure query.
		return checkAuthorized(ctx, tx, a, time.Time{}, "", trace)
	}
	if deadline != nil {
		return commitAuthorized(ctx, tx, a, *deadline, model.ErrorStaleLease, trace)
	}
	return commitAuthorized(ctx, tx, a, time.Time{}, "", trace)
}

type Subscription struct {
	ID             model.ID
	Revision       int64
	Status, Target string
	Expires        time.Time
}

func bindingKey(snap authSnapshot) string {
	snap.Scopes = nil
	key, _, _ := digestJSON(snap)
	return key
}

func subscription(ctx context.Context, tx *sql.Tx, a A3A4Actor, key string) (Subscription, error) {
	var b Subscription
	err := tx.QueryRowContext(ctx, `SELECT s.subscription_id,s.revision,CASE WHEN s.status='active' AND s.expires_at<=clock_timestamp() THEN 'expired' ELSE s.status END,s.target_ref,s.expires_at
 FROM subscriptions s JOIN subscription_bindings b ON b.owner_id=s.owner_id AND b.current_subscription_id=s.subscription_id AND b.binding_key=s.binding_key AND b.revision=s.revision
 WHERE s.owner_id=$1 AND s.binding_key=$2`, a.OwnerID, key).Scan(&b.ID, &b.Revision, &b.Status, &b.Target, &b.Expires)
	return b, err
}

// Bind uses an empty operation to query. The target is a host-verified reference.
func (s *A3A4Store) Bind(ctx context.Context, a A3A4Actor, op string, expected Subscription, ttl time.Duration) (Subscription, error) {
	var b Subscription
	err := s.protected(ctx, a, "assignment.subscribe", func(tx *sql.Tx, snap authSnapshot, _ int64) error {
		key := bindingKey(snap)
		old, err := subscription(ctx, tx, a, key)
		if err != nil && (!errors.Is(err, sql.ErrNoRows) || op != "subscribe") {
			return err
		}
		if op == "" {
			b = old
			return nil
		}
		if old.Revision != expected.Revision || old.ID != expected.ID {
			return operationError(model.ErrorConflict, nil)
		}
		if ttl.Microseconds() <= 0 && op != "unsubscribe" {
			return operationError(model.ErrorInvalidArgument, nil)
		}
		switch op {
		case "subscribe":
			if old.Status == "active" || expected.Target == "" {
				return operationError(model.ErrorConflict, nil)
			}
			if old.Status == "expired" {
				if _, err = tx.ExecContext(ctx, `UPDATE subscriptions SET status='expired' WHERE owner_id=$1 AND subscription_id=$2`, a.OwnerID, old.ID); err != nil {
					return err
				}
			}
			id, err := model.NewID()
			if err != nil {
				return err
			}
			_, filters, err := digestJSON(map[string]any{"authorization_binding": snap, "event": "dispatch.offered"})
			if err != nil {
				return err
			}
			if _, err = tx.ExecContext(ctx, `INSERT INTO subscriptions(owner_id,subscription_id,binding_key,agent_id,instance_binding_key,filters,revision,expires_at,status,target_ref)
 VALUES($1,$2,$3,$4,$5,$6,$7,clock_timestamp()+$8*interval '1 microsecond','active',$9)`, a.OwnerID, id, key, a.AgentID, snap.InstanceBindingKey, filters, old.Revision+1, ttl.Microseconds(), expected.Target); err != nil {
				return err
			}
			_, err = tx.ExecContext(ctx, `INSERT INTO subscription_bindings(owner_id,binding_key,current_subscription_id,revision) VALUES($1,$2,$3,$4)
 ON CONFLICT(owner_id,binding_key) DO UPDATE SET current_subscription_id=excluded.current_subscription_id,revision=excluded.revision,updated_at=now()`, a.OwnerID, key, id, old.Revision+1)
			if err != nil {
				return err
			}
		case "renew", "unsubscribe":
			r, err := tx.ExecContext(ctx, `UPDATE subscriptions SET revision=revision+1,updated_at=now(),status=CASE WHEN $4 THEN 'unsubscribed' ELSE 'active' END,
 expires_at=CASE WHEN $4 THEN expires_at ELSE clock_timestamp()+$5*interval '1 microsecond' END
 WHERE owner_id=$1 AND subscription_id=$2 AND revision=$3 AND status='active' AND expires_at>clock_timestamp()`, a.OwnerID, old.ID, old.Revision, op == "unsubscribe", ttl.Microseconds())
			if err != nil {
				return err
			}
			if requireOneRow(r, "binding") != nil {
				return operationError(model.ErrorConflict, nil)
			}
			if _, err = tx.ExecContext(ctx, `UPDATE subscription_bindings SET revision=revision+1,updated_at=now() WHERE owner_id=$1 AND binding_key=$2`, a.OwnerID, key); err != nil {
				return err
			}
		default:
			return operationError(model.ErrorInvalidArgument, nil)
		}
		b, err = subscription(ctx, tx, a, key)
		if err != nil {
			return err
		}
		return appendA3A4Event(ctx, tx, a.OwnerID, a.WorkflowID, a.AgentID, a.RecoveryEpoch, "subscription."+op, b.Revision, map[string]any{"subscription_id": b.ID}, new([]string))
	})
	if err != nil {
		return Subscription{}, err
	}
	return b, nil
}

type Invitation struct {
	Owner, Project, Workflow, Task, Dispatch model.ID
	Generation                               int64
	Epoch                                    string
}

// Offer is a scheduler operation for a preselected and authorized candidate.
func (s *A3A4Store) Offer(ctx context.Context, a A3A4Actor, ttl time.Duration) (Invitation, error) {
	var v Invitation
	err := s.protected(ctx, a, permissionTaskClaim, func(tx *sql.Tx, snap authSnapshot, rev int64) error {
		if ttl.Microseconds() <= 0 {
			return operationError(model.ErrorInvalidArgument, nil)
		}
		id, err := model.NewID()
		if err != nil {
			return err
		}
		v = Invitation{a.OwnerID, a.ProjectID, a.WorkflowID, a.TaskID, id, 0, a.RecoveryEpoch}
		var round sql.NullString
		err = tx.QueryRowContext(ctx, `UPDATE tasks SET current_dispatch_id=$4,current_dispatch_generation=generation WHERE owner_id=$1 AND task_id=$2 AND workflow_id=$3 AND status='ready' AND active_lease_id IS NULL AND current_dispatch_id IS NULL RETURNING generation,round_id`, a.OwnerID, a.TaskID, a.WorkflowID, id).Scan(&v.Generation, &round)
		if err != nil {
			return err
		}
		_, binding, err := digestJSON(snap)
		if err != nil {
			return err
		}
		_, err = tx.ExecContext(ctx, `INSERT INTO assignments(owner_id,dispatch_id,project_id,workflow_id,task_id,generation,round_id,graph_rev,agent_id,instance_binding_key,recovery_epoch,dispatch_expires_at,status,authorization_binding)
 VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,clock_timestamp()+$12*interval '1 microsecond','offered',$13)`, a.OwnerID, id, a.ProjectID, a.WorkflowID, a.TaskID, v.Generation, round, rev, a.AgentID, snap.InstanceBindingKey, a.RecoveryEpoch, ttl.Microseconds(), binding)
		if err != nil {
			return err
		}
		return appendA3A4Event(ctx, tx, a.OwnerID, a.WorkflowID, a.AgentID, a.RecoveryEpoch, "dispatch.offered", v.Generation, map[string]any{"binding": bindingKey(snap), "dispatch_id": id, "task_id": a.TaskID, "project_id": a.ProjectID, "generation": v.Generation}, new([]string))
	})
	if err != nil {
		return Invitation{}, err
	}
	return v, nil
}

func currentOffer(ctx context.Context, tx *sql.Tx, a A3A4Actor, snap authSnapshot, rev int64, id model.ID) (Invitation, error) {
	v := Invitation{Owner: a.OwnerID, Project: a.ProjectID, Workflow: a.WorkflowID, Task: a.TaskID, Epoch: a.RecoveryEpoch}
	var raw []byte
	err := tx.QueryRowContext(ctx, `SELECT d.dispatch_id,d.generation,d.authorization_binding FROM tasks t JOIN assignments d ON d.owner_id=t.owner_id AND d.task_id=t.task_id AND d.workflow_id=t.workflow_id AND d.dispatch_id=t.current_dispatch_id AND d.generation=t.generation AND d.generation=t.current_dispatch_generation AND d.round_id IS NOT DISTINCT FROM t.round_id
 WHERE d.owner_id=$1 AND d.project_id=$2 AND d.workflow_id=$3 AND d.task_id=$4 AND d.agent_id=$5 AND d.recovery_epoch=$6 AND d.graph_rev=$7 AND d.instance_binding_key IN ('unbound',$8) AND ($9::text='' OR d.dispatch_id::text=$9) AND d.status='offered' AND t.status='ready' AND t.active_lease_id IS NULL AND d.dispatch_expires_at>clock_timestamp()`, a.OwnerID, a.ProjectID, a.WorkflowID, a.TaskID, a.AgentID, a.RecoveryEpoch, rev, snap.InstanceBindingKey, string(id)).Scan(&v.Dispatch, &v.Generation, &raw)
	if err != nil {
		return Invitation{}, err
	}
	if err = validateDispatchAuthorization(raw, snap); err != nil {
		return Invitation{}, err
	}
	return v, nil
}

// Assignments lists the authorized Task session or looks up one exact invitation.
func (s *A3A4Store) Assignments(ctx context.Context, a A3A4Actor, id model.ID) ([]Invitation, error) {
	var v Invitation
	err := s.protected(ctx, a, "assignment.read", func(tx *sql.Tx, snap authSnapshot, rev int64) error {
		var err error
		v, err = currentOffer(ctx, tx, a, snap, rev, id)
		return err
	})
	if errors.Is(err, sql.ErrNoRows) && id == "" {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return []Invitation{v}, nil
}

// Dequeue leases a wakeup for redelivery until acknowledged. A missed wakeup
// never affects manual access to a still valid assignment.
func (s *A3A4Store) Dequeue(ctx context.Context, a A3A4Actor) (Invitation, Subscription, model.ID, error) {
	var v Invitation
	var b Subscription
	var event model.ID
	err := s.protected(ctx, a, "assignment.subscribe", func(tx *sql.Tx, snap authSnapshot, rev int64) error {
		var err error
		b, err = subscription(ctx, tx, a, bindingKey(snap))
		if err != nil {
			return err
		}
		if b.Status != "active" {
			return sql.ErrNoRows
		}
		v, err = currentOffer(ctx, tx, a, snap, rev, "")
		if err != nil {
			return err
		}
		return tx.QueryRowContext(ctx, `UPDATE wake_outbox SET retry_count=retry_count+1,next_attempt_at=clock_timestamp()+interval '15 seconds'
 WHERE owner_id=$1 AND destination_key=$2 AND delivery_metadata->>'revision'=$3 AND delivery_metadata->>'dispatch_id'=$4 AND delivered_at IS NULL AND next_attempt_at<=clock_timestamp() AND clock_timestamp()<$5 RETURNING event_id`, a.OwnerID, string(b.ID), fmt.Sprint(b.Revision), string(v.Dispatch), b.Expires).Scan(&event)
	})
	if err != nil {
		return Invitation{}, Subscription{}, "", err
	}
	return v, b, event, nil
}

func (s *A3A4Store) Acknowledge(ctx context.Context, a A3A4Actor, event, sub model.ID) error {
	return s.protected(ctx, a, "assignment.subscribe", func(tx *sql.Tx, snap authSnapshot, _ int64) error {
		r, err := tx.ExecContext(ctx, `UPDATE wake_outbox w SET delivered_at=coalesce(delivered_at,now()) FROM subscriptions s
 WHERE w.owner_id=$1 AND w.event_id=$2 AND w.destination_key=$3 AND s.owner_id=w.owner_id AND s.subscription_id::text=w.destination_key AND s.binding_key=$4 AND w.retry_count>0`, a.OwnerID, event, string(sub), bindingKey(snap))
		if err != nil {
			return err
		}
		return requireOneRow(r, "wake acknowledgement")
	})
}

// PullCandidate never converts an outstanding push route to a pull.
func (s *A3A4Store) PullCandidate(ctx context.Context, a A3A4Actor) (bool, error) {
	var ok bool
	err := s.protected(ctx, a, permissionTaskClaim, func(tx *sql.Tx, _ authSnapshot, _ int64) error {
		return tx.QueryRowContext(ctx, `SELECT status='ready' AND active_lease_id IS NULL AND current_dispatch_id IS NULL FROM tasks WHERE owner_id=$1 AND task_id=$2 AND workflow_id=$3 FOR UPDATE`, a.OwnerID, a.TaskID, a.WorkflowID).Scan(&ok)
	})
	return err == nil && ok, err
}

// ExpireOffer separates the dispatch TTL from the subscription and lease TTLs.
func (s *A3A4Store) ExpireOffer(ctx context.Context, a A3A4Actor, id model.ID) error {
	return s.protected(ctx, a, permissionTaskClaim, func(tx *sql.Tx, snap authSnapshot, _ int64) error {
		hint, e := lockAssignment(ctx, tx, a.OwnerID, id, new([]string))
		if e != nil {
			return e
		}
		if hint.projectID != a.ProjectID || hint.workflowID != a.WorkflowID || hint.taskID != a.TaskID || hint.agentID != a.AgentID || hint.recoveryEpoch != a.RecoveryEpoch || validateDispatchAuthorization(hint.authorizationRaw, snap) != nil {
			return operationError(model.ErrorStaleDispatch, nil)
		}
		r, e := tx.ExecContext(ctx, `WITH expired AS (UPDATE assignments SET status='expired' WHERE owner_id=$1 AND dispatch_id=$2 AND status='offered' AND dispatch_expires_at<=clock_timestamp() RETURNING task_id)
 UPDATE tasks t SET current_dispatch_id=NULL,current_dispatch_generation=NULL FROM expired x WHERE t.owner_id=$1 AND t.task_id=x.task_id AND t.current_dispatch_id=$2 AND t.active_lease_id IS NULL`, a.OwnerID, id)
		if e != nil {
			return e
		}
		if e = requireOneRow(r, "expire dispatch"); e != nil {
			return e
		}
		return appendA3A4Event(ctx, tx, a.OwnerID, a.WorkflowID, a.AgentID, a.RecoveryEpoch, "dispatch.expired", hint.generation, map[string]any{"dispatch_id": id, "task_id": a.TaskID}, new([]string))
	})
}
