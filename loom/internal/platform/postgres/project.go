package postgres

import (
	"context"
	"database/sql"
	"fmt"
	"time"

	"github.com/ningzio/agent-todo/loom/internal/agent"
	"github.com/ningzio/agent-todo/loom/model"
)

type TaskExecutionActor = A3A4Actor

// No task, instance, or session is needed to discover work.
type ProjectSubscriptionActor struct {
	OwnerID, ProjectID, AgentID, CredentialID, GrantID model.ID
	CredentialVersion, GrantVersion                    int64
	RecoveryEpoch, Destination, Filter                 string
	OnlineVerifiedAt                                   time.Time
	OuterScopes                                        []string
}

func (p ProjectSubscriptionActor) principal() A3A4Actor {
	return A3A4Actor{OwnerID: p.OwnerID, ProjectID: p.ProjectID, AgentID: p.AgentID, CredentialID: p.CredentialID, GrantID: p.GrantID, CredentialVersion: p.CredentialVersion, GrantVersion: p.GrantVersion, RecoveryEpoch: p.RecoveryEpoch, OnlineVerifiedAt: p.OnlineVerifiedAt, OuterScopes: p.OuterScopes}
}

func audience(a A3A4Actor) string {
	key, _, _ := digestJSON([]any{a.OwnerID, a.ProjectID, a.AgentID, a.CredentialID, a.CredentialVersion, a.GrantID, a.GrantVersion, a.RecoveryEpoch})
	return key
}

func (p ProjectSubscriptionActor) key() string {
	key, _, _ := digestJSON([]string{audience(p.principal()), p.Filter, p.Destination})
	return key
}

func projectClock(ctx context.Context, tx *sql.Tx, a A3A4Actor) error {
	var ok bool
	if err := tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT FROM credential_ceilings c JOIN event_counters e USING(owner_id)
 WHERE c.owner_id=$1 AND credential_id=$2 AND stream_id='root' AND recovery_epoch=$3 AND c.status='active'
 AND (expires_at IS NULL OR expires_at>clock_timestamp()) AND (issuer_ref='local' OR (issuer_ref='oauth' AND $4::timestamptz<=clock_timestamp() AND $4::timestamptz+$5*interval '1 microsecond'>clock_timestamp())))`, a.OwnerID, a.CredentialID, a.RecoveryEpoch, a.OnlineVerifiedAt, agent.SuggestedOAuthFreshness.Microseconds()).Scan(&ok); err != nil {
		return err
	}
	if !ok {
		return operationError(model.ErrorAuthorizationChanged, nil)
	}
	return nil
}

// Only an offer can require a scheduler's additional Workflow ceiling.
type SchedulerActor struct {
	ProjectSubscriptionActor
	WorkflowGrantID      model.ID
	WorkflowGrantVersion int64
}

type offerAuthorization struct {
	target    TaskExecutionActor
	scheduler SchedulerActor
}

// Acquire the union in canonical order, including both principals on Offer.
func (s *A3A4Store) project(ctx context.Context, p ProjectSubscriptionActor, action string, offer *offerAuthorization, fn func(*sql.Tx) error) error {
	a := p.principal()
	if a.GrantVersion < 1 || a.CredentialVersion < 1 || a.RecoveryEpoch == "" || action == "assignment.subscribe" && (p.Destination == "" || p.Filter != "dispatch.offered") {
		return operationError(model.ErrorInvalidArgument, nil)
	}
	keys := a.guardKeys()[:2]
	versions := map[string]int64{keys[0]: a.CredentialVersion, keys[1]: a.GrantVersion}
	var others []A3A4Actor
	if offer != nil {
		target := offer.target
		others = append(others, target)
		a.WorkflowID = target.WorkflowID
		a.WorkflowGrantID = offer.scheduler.WorkflowGrantID
		a.WorkflowGrantVersion = offer.scheduler.WorkflowGrantVersion
		keys = append(keys, a.guardKeys()[2])
		versions[keys[2]] = a.WorkflowGrantVersion
		if target.OwnerID != a.OwnerID || target.ProjectID != a.ProjectID || target.AgentID == a.AgentID || target.RecoveryEpoch != a.RecoveryEpoch {
			return operationError(model.ErrorPermissionDenied, nil)
		}
		if err := s.preflight(target, permissionTaskClaim); err != nil {
			return err
		}
		for i, k := range target.guardKeys() {
			keys = append(keys, k)
			versions[k] = []int64{target.CredentialVersion, target.GrantVersion, target.WorkflowGrantVersion, target.SessionVersion}[i]
		}
	}
	if e := s.journal.checkAuthority(a); e != nil {
		return e
	}
	tx, finish, err := s.beginAuthorized(ctx, a, others...)
	if err != nil {
		return err
	}
	defer finish()
	if err = lockGuards(ctx, tx, a.OwnerID, keys, versions, new([]string)); err != nil {
		return err
	}
	if _, err = s.authorize(ctx, tx, a, action); err != nil {
		return err
	}
	if action == "assignment.subscribe" {
		if _, err = tx.ExecContext(ctx, "SELECT pg_advisory_xact_lock(hashtextextended($1,1))", p.key()); err != nil {
			return err
		}
	}
	if err = fn(tx); err != nil {
		return err
	}
	if err = projectClock(ctx, tx, a); err != nil {
		return err
	}
	if offer != nil {
		return commitAuthorized(ctx, tx, offer.target, time.Time{}, "", nil)
	}
	if action == "assignment.read" {
		return nil
	}
	return tx.Commit()
}

// Only public references are exposed. Recheck the offered session, optional
// workflow grant and live task pointer in one snapshot before each delivery.
func projectOffers(ctx context.Context, tx *sql.Tx, a A3A4Actor, id model.ID) ([]Invitation, error) {
	rows, err := tx.QueryContext(ctx, `SELECT d.workflow_id,d.task_id,d.dispatch_id,d.generation
 FROM assignments d JOIN tasks t USING(owner_id,workflow_id,task_id)
 JOIN workflows w USING(owner_id,workflow_id,project_id)
 JOIN agents ag ON ag.owner_id=d.owner_id AND ag.agent_id=d.agent_id AND ag.status='active' AND ag.current_card_version::text=d.authorization_binding->>'card_version' AND t.definition_rev::text=d.authorization_binding->>'definition_rev'
 JOIN task_session_permissions s ON s.owner_id=d.owner_id AND s.task_id=t.task_id AND s.agent_id=d.agent_id AND s.session_key=d.authorization_binding->>'session_key'
 JOIN agent_instances i ON i.owner_id=s.owner_id AND i.agent_id=s.agent_id AND i.instance_id=s.instance_id AND i.generation=s.instance_generation
 LEFT JOIN grants g ON g.owner_id=d.owner_id AND g.project_id=d.project_id AND g.workflow_id=d.workflow_id AND g.subject_key=$6
 WHERE d.owner_id=$1 AND d.project_id=$2 AND d.agent_id=$3 AND d.recovery_epoch=$4 AND ($5='' OR d.dispatch_id::text=$5)
 AND d.status='offered' AND d.dispatch_expires_at>clock_timestamp() AND w.status IN ('open','running') AND w.graph_rev=d.graph_rev
 AND t.current_dispatch_id=d.dispatch_id AND t.current_dispatch_generation=d.generation AND t.generation=d.generation AND t.status='ready' AND t.active_lease_id IS NULL AND d.round_id IS NOT DISTINCT FROM t.round_id AND `+currentRound+`
 AND d.authorization_binding->>'credential_id'=$7 AND d.authorization_binding->>'credential_version'=$8 AND d.authorization_binding->>'grant_id'=$9 AND d.authorization_binding->>'grant_version'=$10
 AND i.status='active' AND (i.expires_at IS NULL OR i.expires_at>clock_timestamp()) AND s.status='active' AND s.version::text=d.authorization_binding->>'session_version'
 AND s.instance_id::text=d.authorization_binding->>'instance_id' AND s.instance_generation::text=d.authorization_binding->>'instance_generation'
 AND g.grant_id::text IS NOT DISTINCT FROM (d.authorization_binding->>'workflow_grant_id') AND (g.grant_id IS NULL OR (g.status='active' AND g.version::text=d.authorization_binding->>'workflow_grant_version'))
 ORDER BY d.dispatch_id`, a.OwnerID, a.ProjectID, a.AgentID, a.RecoveryEpoch, string(id), subjectKey(a.AgentID), string(a.CredentialID), fmt.Sprint(a.CredentialVersion), string(a.GrantID), fmt.Sprint(a.GrantVersion))
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var out []Invitation
	for rows.Next() {
		v := Invitation{Owner: a.OwnerID, Project: a.ProjectID, Epoch: a.RecoveryEpoch}
		if err = rows.Scan(&v.Workflow, &v.Task, &v.Dispatch, &v.Generation); err != nil {
			return nil, err
		}
		out = append(out, v)
	}
	if err = rows.Err(); err != nil {
		return nil, err
	}
	if id != "" && len(out) == 0 {
		return nil, sql.ErrNoRows
	}
	return out, nil
}
