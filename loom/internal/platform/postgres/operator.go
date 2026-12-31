package postgres

import (
	"context"
	"database/sql"

	"github.com/ningzio/agent-todo/loom/internal/transport/operator"
	"github.com/ningzio/agent-todo/loom/model"
)

// Decision is resolved by a trusted operator host, never from CLI parameters.
// Each approval binds the exact action, target and independently observed data.
type Decision struct {
	Target                                  ApprovalTarget
	Provider                                string
	Action, Ref, Evidence, Reason, Criteria string
	Approver                                model.ID
	Result                                  model.ID `json:",omitempty"`
	Version, Usage                          int64
}
type Control struct {
	Store   *A3A4Store
	Request ClaimRequest
	Resolve func(context.Context, string) (Decision, error)
}

func (h Control) Execute(ctx context.Context, c operator.Command) (string, error) {
	a, s := h.Request.Actor, h.Store
	denied := operationError(model.ErrorPermissionDenied, nil)
	if !c.Valid() {
		return "", denied
	}
	if c.Action == "status" || c.Action == "candidates" {
		page, err := s.Snapshot(ctx, a, Position{}, 1)
		if err != nil {
			return "", err
		}
		if c.Action == "status" {
			return page.View.Status, nil
		}
		if page.View.Status != "ready" {
			return "no_candidate", nil
		}
		ok, err := s.PullCandidate(ctx, a)
		if err != nil {
			return "", err
		}
		if !ok {
			return "push_assigned", nil
		}
		return "pull_candidate", nil
	}
	if h.Resolve == nil {
		return "", denied
	}
	d, e := h.Resolve(ctx, c.Approval)
	if e != nil || d.Target != TargetFor(h.Request, d.Target.Generation, d.Target.GraphRevision) || d.Target.Generation < 1 || d.Target.GraphRevision < 1 || d.Action != c.Action || d.Ref != c.Approval || d.Evidence == "" || d.Approver == "" {
		return "", denied
	}
	if e = s.register(ctx, a.OwnerID, a.RecoveryEpoch, "permit", "approval/"+d.Ref, d); e != nil {
		return "", e
	}
	ctx = context.WithValue(ctx, approvalKey{}, d)
	ctx = context.WithValue(ctx, operatorActor{}, a)
	switch c.Action {
	case "rework":
		e = s.Rework(ctx, a, d.Result, d.Version, d.Reason, d.Criteria)
	case "cancel":
		e = s.Interrupt(ctx, a, h.Request.LeaseID, true)
	case "revoke":
		_, e = s.RevokeGrant(ctx, a.OwnerID, a.GrantID, d.Approver, a.RecoveryEpoch, a.GrantVersion)
	case "reconcile":
		e = s.AccountRequest(ctx, a.OwnerID, h.Request.AttemptID, d.Provider, d.Usage, true, d.Evidence)
	case "unblock":
		e = s.protected(ctx, a, "task.unblock", func(tx *sql.Tx, _ authSnapshot, _ int64) error {
			r, err := tx.ExecContext(ctx, `UPDATE tasks SET status='ready',blocked_by='[]' WHERE owner_id=$1 AND task_id=$2 AND workflow_id=$3 AND status='waiting' AND generation=$4 AND active_lease_id IS NULL AND blocked_by='[]'
 AND NOT EXISTS(SELECT FROM input_bindings WHERE owner_id=$1 AND task_id=$2 AND generation=$4 AND binding_status<>'accepted')
 AND NOT EXISTS(SELECT FROM physical_slots WHERE owner_id=$1 AND status IN ('quarantine','unknown'))
 AND NOT EXISTS(SELECT FROM effects WHERE owner_id=$1 AND status<>'confirmed')
 AND NOT EXISTS(SELECT FROM budget_requests WHERE owner_id=$1 AND status='unknown')`, a.OwnerID, a.TaskID, a.WorkflowID, d.Version)
			if err != nil {
				return err
			}
			if err = requireOneRow(r, "unblock"); err != nil {
				return err
			}
			return appendA3A4Event(ctx, tx, a.OwnerID, a.WorkflowID, d.Approver, a.RecoveryEpoch, "task.unblocked", d.Version, map[string]any{"task_id": a.TaskID, "evidence": d.Evidence, "approval": d.Ref}, new([]string))
		})
	default:
		return "", denied
	}
	if e != nil {
		return "", e
	}
	return c.Action + " committed", nil
}

type (
	approvalProbe  struct{}
	approvalKey    struct{}
	operatorActor  struct{}
	ApprovalTarget struct {
		WorkflowGrant                                                                                  model.ID `json:",omitempty"`
		WorkflowGrantVersion                                                                           int64
		Owner, Project, Workflow, Task, Agent, Instance, Credential, Grant, Attempt, Lease             model.ID
		Epoch, Session                                                                                 string
		InstanceGeneration, CredentialVersion, GrantVersion, SessionVersion, Generation, GraphRevision int64
	}
)

func TargetFor(r ClaimRequest, generation, revision int64) ApprovalTarget {
	a := r.Actor
	return ApprovalTarget{a.WorkflowGrantID, a.WorkflowGrantVersion, a.OwnerID, a.ProjectID, a.WorkflowID, a.TaskID, a.AgentID, a.InstanceID, a.CredentialID, a.GrantID, r.AttemptID, r.LeaseID, a.RecoveryEpoch, a.SessionKey, a.InstanceGeneration, a.CredentialVersion, a.GrantVersion, a.SessionVersion, generation, revision}
}

func checkTarget(ctx context.Context, tx *sql.Tx, a A3A4Actor) error {
	d, approved := ctx.Value(approvalKey{}).(Decision)
	var gen, rev int64
	if err := tx.QueryRowContext(ctx, `SELECT generation,graph_rev FROM tasks JOIN workflows USING(owner_id,workflow_id) WHERE owner_id=$1 AND project_id=$2 AND workflow_id=$3 AND task_id=$4`, a.OwnerID, a.ProjectID, a.WorkflowID, a.TaskID).Scan(&gen, &rev); err != nil {
		return err
	}
	if !approved {
		return nil
	}
	if gen != d.Target.Generation || rev != d.Target.GraphRevision {
		return operationError(model.ErrorConflict, nil)
	}
	if ctx.Value(approvalProbe{}) == true {
		return nil
	}
	_, raw, err := digestJSON(d)
	if err != nil {
		return err
	}
	_, err = tx.ExecContext(ctx, `INSERT INTO supervisor_facts(owner_id,evidence_ref,operation,observation) VALUES($1,$2,'operator',$3)`, a.OwnerID, d.Ref, raw)
	return err
}
