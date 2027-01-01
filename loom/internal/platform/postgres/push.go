package postgres

import (
	"context"
	"database/sql"
	"errors"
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
	tx, finish, err := s.beginAuthorized(ctx, a)
	if err != nil {
		return err
	}
	defer finish()
	var trace []string
	if err = lockActor(ctx, tx, a, &trace); err != nil {
		return err
	}
	snap, err := s.authorize(ctx, tx, a, action)
	if err != nil {
		return err
	}
	if action == "task.rework" || action == "task.expand" || action == permissionTaskEffect || action == "task.unblock" {
		if _, err = tx.ExecContext(ctx, "SELECT 1 FROM workflows WHERE owner_id=$1 AND workflow_id=$2 FOR UPDATE", a.OwnerID, a.WorkflowID); err != nil {
			return err
		}
	}
	project, status, rev, err := lockWorkflow(ctx, tx, a.OwnerID, a.WorkflowID, &trace)
	if err != nil {
		return err
	}
	workflowMutable := status == "running" || status == "open" ||
		(action == "task.rework" || action == "task.reconcile") && (status == "succeeded" || status == "failed")
	if project != a.ProjectID || action != "grant.revoke" && !workflowMutable {
		return operationError(model.ErrorAuthorizationChanged, nil)
	}
	if _, _, err = lockAgentAndInstance(ctx, tx, a, &trace); err != nil {
		return err
	}
	if err = checkTarget(ctx, tx, a); err != nil {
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
	ID       model.ID  `json:"subscription_id"`
	Revision int64     `json:"revision"`
	Status   string    `json:"status"`
	Target   string    `json:"target"`
	Expires  time.Time `json:"expires_at"`
}

func subscriptionFilters(a A3A4Actor) ([]byte, error) {
	_, filters, err := digestJSON(map[string]any{
		"audience": audience(a), "event": "dispatch.offered",
		"authorization_binding": map[string]any{
			"project_id": a.ProjectID, "credential_id": a.CredentialID, "credential_version": a.CredentialVersion,
			"grant_id": a.GrantID, "grant_version": a.GrantVersion,
		},
	})
	return filters, err
}

func subscription(ctx context.Context, tx *sql.Tx, p ProjectSubscriptionActor) (Subscription, error) {
	filters, err := subscriptionFilters(p.principal())
	if err != nil {
		return Subscription{}, err
	}
	// The binding key and audience already include the project. Only a
	// genuinely absent project_id can be upgraded from the legacy filter.
	// Distinguish a mismatch from an absent row so subscribe cannot replace it.
	var b Subscription
	var matches bool
	err = tx.QueryRowContext(ctx, `SELECT s.subscription_id,s.revision,
 CASE WHEN s.status='active' AND s.expires_at<=clock_timestamp() THEN 'expired' ELSE s.status END,s.target_ref,s.expires_at,
 s.agent_id=$3 AND s.target_ref=$4 AND (s.filters @> $5::jsonb OR
   (NOT (s.filters->'authorization_binding' ? 'project_id') AND s.filters @> ($5::jsonb #- '{authorization_binding,project_id}')))
 FROM subscriptions s JOIN subscription_bindings b ON b.owner_id=s.owner_id AND b.current_subscription_id=s.subscription_id AND b.binding_key=s.binding_key AND b.revision=s.revision
 WHERE s.owner_id=$1 AND s.binding_key=$2 FOR UPDATE OF s`, p.OwnerID, p.key(), p.AgentID, p.Destination, filters).
		Scan(&b.ID, &b.Revision, &b.Status, &b.Target, &b.Expires, &matches)
	if err == nil && !matches {
		return Subscription{}, operationError(model.ErrorPermissionDenied, nil)
	}
	return b, err
}

// Bind uses an empty operation to query. The target is a host-verified reference.
func (s *A3A4Store) Bind(ctx context.Context, p ProjectSubscriptionActor, op string, expected Subscription, ttl time.Duration) (Subscription, error) {
	a := p.principal()
	var b Subscription
	err := s.project(ctx, p, "assignment.subscribe", nil, func(tx *sql.Tx) error {
		key := p.key()

		old, err := subscription(ctx, tx, p)
		if err != nil && (!errors.Is(err, sql.ErrNoRows) || op != "subscribe") {
			return err
		}
		if op == "" {
			b = old
			return nil
		}
		if old.Revision != expected.Revision || old.ID != expected.ID || expected.Target != p.Destination {
			return operationError(model.ErrorConflict, nil)
		}
		if ttl.Microseconds() <= 0 && op != "unsubscribe" {
			return operationError(model.ErrorInvalidArgument, nil)
		}
		switch op {
		case "subscribe":
			if old.Status == "active" {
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
			filters, err := subscriptionFilters(a)
			if err != nil {
				return err
			}
			if _, err = tx.ExecContext(ctx, `INSERT INTO subscriptions(owner_id,subscription_id,binding_key,agent_id,instance_binding_key,filters,revision,expires_at,status,target_ref)
 VALUES($1,$2,$3,$4,$5,$6,$7,clock_timestamp()+$8*interval '1 microsecond','active',$9)`, a.OwnerID, id, key, a.AgentID, "unbound", filters, old.Revision+1, ttl.Microseconds(), expected.Target); err != nil {
				return err
			}
			_, err = tx.ExecContext(ctx, `INSERT INTO subscription_bindings(owner_id,binding_key,current_subscription_id,revision) VALUES($1,$2,$3,$4)
 ON CONFLICT(owner_id,binding_key) DO UPDATE SET current_subscription_id=excluded.current_subscription_id,revision=excluded.revision,updated_at=now()`, a.OwnerID, key, id, old.Revision+1)
			if err != nil {
				return err
			}
		case "renew", "unsubscribe":
			r, err := tx.ExecContext(ctx, `UPDATE subscriptions SET revision=revision+1,updated_at=now(),status=CASE WHEN $4 THEN 'unsubscribed' ELSE 'active' END,
 expires_at=CASE WHEN $4 THEN expires_at ELSE clock_timestamp()+$5*interval '1 microsecond' END,
 filters=CASE WHEN $4 THEN filters ELSE jsonb_set(filters,'{authorization_binding,project_id}',to_jsonb($6::text)) END
 WHERE owner_id=$1 AND subscription_id=$2 AND revision=$3 AND status='active' AND expires_at>clock_timestamp()`, a.OwnerID, old.ID, old.Revision, op == "unsubscribe", ttl.Microseconds(), string(p.ProjectID))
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
		b, err = subscription(ctx, tx, p)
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
func (s *A3A4Store) Offer(ctx context.Context, scheduler SchedulerActor, a TaskExecutionActor, ttl time.Duration) (Invitation, error) {
	var v Invitation
	err := s.project(ctx, scheduler.ProjectSubscriptionActor, "assignment.offer", &offerAuthorization{a, scheduler}, func(tx *sql.Tx) error {
		snap, err := s.authorize(ctx, tx, a, permissionTaskClaim)
		if err != nil {
			return err
		}
		project, status, rev, err := lockWorkflow(ctx, tx, a.OwnerID, a.WorkflowID, new([]string))
		if err != nil {
			return err
		}
		if project != a.ProjectID || status != "running" {
			return operationError(model.ErrorConflict, nil)
		}
		_, card, err := lockAgentAndInstance(ctx, tx, a, new([]string))
		if err != nil {
			return err
		}
		def, _, err := readTaskDefinitionHint(ctx, tx, a.OwnerID, a.TaskID)
		if err != nil {
			return err
		}
		if err = cardEligible(ctx, tx, a, card, def); err != nil {
			return err
		}
		if ttl.Microseconds() <= 0 {
			return operationError(model.ErrorInvalidArgument, nil)
		}
		id, err := model.NewID()
		if err != nil {
			return err
		}
		v = Invitation{a.OwnerID, a.ProjectID, a.WorkflowID, a.TaskID, id, 0, a.RecoveryEpoch}
		var round sql.NullString
		err = tx.QueryRowContext(ctx, `UPDATE tasks t SET current_dispatch_id=$4,current_dispatch_generation=generation WHERE owner_id=$1 AND task_id=$2 AND workflow_id=$3 AND status='ready' AND active_lease_id IS NULL AND current_dispatch_id IS NULL AND `+currentRound+` RETURNING generation,round_id`, a.OwnerID, a.TaskID, a.WorkflowID, id).Scan(&v.Generation, &round)
		if err != nil {
			return err
		}
		_, binding, err := digestJSON(struct {
			authSnapshot
			CardVersion int64 `json:"card_version"`
			Definition  int64 `json:"definition_rev"`
		}{snap, card, def})
		if err != nil {
			return err
		}
		_, err = tx.ExecContext(ctx, `INSERT INTO assignments(owner_id,dispatch_id,project_id,workflow_id,task_id,generation,round_id,graph_rev,agent_id,instance_binding_key,recovery_epoch,dispatch_expires_at,status,authorization_binding)
 VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,clock_timestamp()+$12*interval '1 microsecond','offered',$13)`, a.OwnerID, id, a.ProjectID, a.WorkflowID, a.TaskID, v.Generation, round, rev, a.AgentID, snap.InstanceBindingKey, a.RecoveryEpoch, ttl.Microseconds(), binding)
		if err != nil {
			return err
		}
		return appendA3A4Event(ctx, tx, a.OwnerID, a.WorkflowID, scheduler.AgentID, a.RecoveryEpoch, "dispatch.offered", v.Generation, map[string]any{"binding": audience(a), "dispatch_id": id, "task_id": a.TaskID, "project_id": a.ProjectID, "generation": v.Generation}, new([]string))
	})
	if err != nil {
		return Invitation{}, err
	}
	return v, nil
}

// Assignments lists the authorized project or looks up one exact invitation.
func (s *A3A4Store) Assignments(ctx context.Context, p ProjectSubscriptionActor, id model.ID) ([]Invitation, error) {
	a := p.principal()
	var list []Invitation
	err := s.project(ctx, p, "assignment.read", nil, func(tx *sql.Tx) error {
		var e error
		list, e = projectOffers(ctx, tx, a, id)
		return e
	})
	if err != nil {
		return nil, err
	}
	return list, nil
}

// Dequeue leases a wakeup for redelivery until acknowledged. A missed wakeup
// never affects manual access to a still valid assignment.
func (s *A3A4Store) Dequeue(ctx context.Context, p ProjectSubscriptionActor) (Invitation, Subscription, model.ID, error) {
	a := p.principal()
	var v Invitation
	var b Subscription
	var event model.ID
	err := s.project(ctx, p, "assignment.subscribe", nil, func(tx *sql.Tx) error {
		var err error
		b, err = subscription(ctx, tx, p)
		if err != nil {
			return err
		}
		if b.Status != "active" {
			return sql.ErrNoRows
		}
		offers, err := projectOffers(ctx, tx, a, "")
		if err != nil {
			return err
		}
		// A renewal advances the revision but preserves the subscription ID.
		// A new binding (even after expiry) gets a fresh ID. Keep the original
		// event, retry deadline and acknowledgement across live renewals.
		for _, v = range offers {
			err = tx.QueryRowContext(ctx, `UPDATE wake_outbox SET retry_count=retry_count+1,next_attempt_at=clock_timestamp()+interval '15 seconds'
 WHERE owner_id=$1 AND destination_key=$2 AND (delivery_metadata->>'revision')::bigint BETWEEN 1 AND $3 AND delivery_metadata->>'dispatch_id'=$4 AND delivered_at IS NULL AND next_attempt_at<=clock_timestamp() AND clock_timestamp()<$5 RETURNING event_id`, a.OwnerID, string(b.ID), b.Revision, string(v.Dispatch), b.Expires).Scan(&event)
			if !errors.Is(err, sql.ErrNoRows) {
				return err
			}
		}
		return sql.ErrNoRows
	})
	if err != nil {
		return Invitation{}, Subscription{}, "", err
	}
	return v, b, event, nil
}

func (s *A3A4Store) Acknowledge(ctx context.Context, p ProjectSubscriptionActor, event, sub model.ID) error {
	a := p.principal()
	return s.project(ctx, p, "assignment.subscribe", nil, func(tx *sql.Tx) error {
		r, err := tx.ExecContext(ctx, `UPDATE wake_outbox w SET delivered_at=coalesce(delivered_at,now()) FROM subscriptions s JOIN subscription_bindings b ON b.owner_id=s.owner_id AND b.binding_key=s.binding_key AND b.current_subscription_id=s.subscription_id AND b.revision=s.revision
 WHERE w.owner_id=$1 AND w.event_id=$2 AND w.destination_key=$3 AND s.owner_id=w.owner_id AND s.subscription_id::text=w.destination_key AND s.binding_key=$4 AND w.retry_count>0
 AND s.status='active' AND s.expires_at>clock_timestamp()`, a.OwnerID, event, string(sub), p.key())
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
		return tx.QueryRowContext(ctx, `SELECT status='ready' AND active_lease_id IS NULL AND current_dispatch_id IS NULL AND `+currentRound+` FROM tasks t WHERE owner_id=$1 AND task_id=$2 AND workflow_id=$3 FOR UPDATE`, a.OwnerID, a.TaskID, a.WorkflowID).Scan(&ok)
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
