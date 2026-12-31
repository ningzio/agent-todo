package postgres

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"slices"
	"time"

	"github.com/ningzio/agent-todo/loom/internal/adapters/gitlocal"
	"github.com/ningzio/agent-todo/loom/model"
)

type ChildResult struct {
	Task                                  model.ID
	Result                                model.ID `json:",omitempty"`
	Generation, Version                   int64
	Status, Input, Repository, Base, Head string
	Requires                              []model.ID
}
type ChildList struct {
	Round                model.ID
	Parent               model.ID
	Generation, Revision int64
	Items                []ChildResult
}

func children(ctx context.Context, tx *sql.Tx, a A3A4Actor) (*ChildList, error) {
	var list ChildList
	e := tx.QueryRowContext(ctx, `SELECT r.round_id,t.task_id,t.generation,w.graph_rev FROM tasks t JOIN workflows w USING(owner_id,workflow_id)
 JOIN child_rounds r ON r.owner_id=t.owner_id AND r.parent_task_id=t.task_id AND r.round_id=t.round_id AND r.status='active'
 WHERE t.owner_id=$1 AND t.task_id=$2 AND t.workflow_id=$3`, a.OwnerID, a.TaskID, a.WorkflowID).Scan(&list.Round, &list.Parent, &list.Generation, &list.Revision)
	if errors.Is(e, sql.ErrNoRows) {
		return nil, nil
	}
	if e != nil {
		return nil, e
	}
	rows, e := tx.QueryContext(ctx, `SELECT t.task_id,t.generation,t.status,coalesce(r.result_id::text,''),coalesce(r.version,0),coalesce(r.input_digest,''),
 coalesce(r.payload->>'repository',''),coalesce(r.payload->>'base',''),coalesce(r.payload->>'head',''),
 coalesce((SELECT jsonb_agg(b.result_id ORDER BY b.edge_id) FROM input_bindings b WHERE b.owner_id=t.owner_id AND b.task_id=t.task_id AND b.generation=t.generation AND b.binding_status='accepted'),'[]')
 FROM tasks t LEFT JOIN results r ON r.owner_id=t.owner_id AND r.task_id=t.task_id AND r.result_id=t.current_result_id AND r.status=t.status
 WHERE t.owner_id=$1 AND t.workflow_id=$2 AND t.round_id=$3 AND t.parent_task_id=$4 ORDER BY t.task_id`, a.OwnerID, a.WorkflowID, list.Round, a.TaskID)
	if e != nil {
		return nil, e
	}
	defer func() { _ = rows.Close() }()
	for rows.Next() {
		var x ChildResult
		var deps []byte
		if e = rows.Scan(&x.Task, &x.Generation, &x.Status, &x.Result, &x.Version, &x.Input, &x.Repository, &x.Base, &x.Head, &deps); e != nil {
			return nil, e
		}
		if e = json.Unmarshal(deps, &x.Requires); e != nil {
			return nil, e
		}
		list.Items = append(list.Items, x)
	}
	if e = rows.Err(); e != nil {
		return nil, e
	}
	if len(list.Items) == 0 {
		return nil, operationError(model.ErrorStaleInput, nil)
	}
	return &list, nil
}

func validateList(ctx context.Context, tx *sql.Tx, a A3A4Actor, list *ChildList) error {
	for _, x := range list.Items {
		if x.Status != "succeeded" || x.Result == "" || x.Input == "" || x.Version < 1 {
			return operationError(model.ErrorStaleInput, nil)
		}
		child := a
		child.TaskID = x.Task
		if err := currentInputs(ctx, tx, child); err != nil {
			return err
		}
		var valid bool
		if err := tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT FROM inputs WHERE owner_id=$1 AND task_id=$2 AND generation=$3 AND digest=$4
 AND payload#>'{source,dependencies}'=coalesce((SELECT jsonb_agg(jsonb_build_array(edge_id,result_id,result_version,result_digest,binding_status) ORDER BY edge_id)
 FROM input_bindings WHERE owner_id=$1 AND task_id=$2 AND generation=$3),'[]'))`, a.OwnerID, x.Task, x.Generation, x.Input).Scan(&valid); err != nil {
			return err
		}
		if !valid {
			return operationError(model.ErrorStaleInput, nil)
		}
	}
	return nil
}

func (s *A3A4Store) AcceptChildren(ctx context.Context, r ClaimRequest, want ChildList) (string, error) {
	a := r.Actor
	var deadline time.Time
	digest, raw, e := digestJSON(want)
	if e != nil {
		return "", e
	}
	e = s.protectedUntil(ctx, a, "task.expand", &deadline, func(tx *sql.Tx, snap authSnapshot, rev int64) error {
		var domain string
		if err := tx.QueryRowContext(ctx, "SELECT resource_domain FROM agent_instances WHERE owner_id=$1 AND instance_id=$2", a.OwnerID, a.InstanceID).Scan(&domain); err != nil {
			return err
		}
		st, err := s.lockLeaseContext(ctx, tx, a, r.LeaseID, snap, "task.expand", domain, new([]string))
		if err != nil {
			return err
		}
		deadline = st.leaseExpiresAt
		if st.attemptStatus != "running" || st.hint.attemptID != r.AttemptID {
			return operationError(model.ErrorStaleLease, nil)
		}
		actual, err := children(ctx, tx, a)
		if err != nil {
			return err
		}
		got, _, err := digestJSON(actual)
		if err != nil {
			return err
		}
		if actual == nil || digest != got {
			return operationError(model.ErrorStaleInput, nil)
		}
		if err = validateList(ctx, tx, a, actual); err != nil {
			return err
		}
		if _, err = tx.ExecContext(ctx, `INSERT INTO child_acceptances(owner_id,parent_task_id,round_id,parent_generation,graph_rev,attempt_id,list_digest,children) VALUES($1,$2,$3,$4,$5,$6,$7,$8)`, a.OwnerID, a.TaskID, want.Round, st.taskGeneration, rev, r.AttemptID, digest, raw); err != nil {
			return err
		}
		return appendA3A4Event(ctx, tx, a.OwnerID, a.WorkflowID, a.AgentID, a.RecoveryEpoch, "children.accepted", rev, map[string]any{"task_id": a.TaskID, "digest": digest}, new([]string))
	})
	if e != nil {
		return "", e
	}
	return digest, nil
}

func acceptedList(ctx context.Context, tx *sql.Tx, a A3A4Actor, attempt model.ID) (*ChildList, string, string, error) {
	list, e := children(ctx, tx, a)
	if e != nil || list == nil {
		return nil, "", "", e
	}
	if e = validateList(ctx, tx, a, list); e != nil {
		return nil, "", "", e
	}
	digest, _, e := digestJSON(list)
	if e != nil {
		return nil, "", "", e
	}
	var manifest string
	e = tx.QueryRowContext(ctx, `SELECT manifest_digest FROM child_acceptances WHERE owner_id=$1 AND parent_task_id=$2 AND attempt_id=$3 AND round_id=$4 AND parent_generation=$5 AND graph_rev=$6 AND list_digest=$7 AND invalidated_at IS NULL`, a.OwnerID, a.TaskID, attempt, list.Round, list.Generation, list.Revision, digest).Scan(&manifest)
	if errors.Is(e, sql.ErrNoRows) {
		e = operationError(model.ErrorStaleInput, nil)
	}
	return list, digest, manifest, e
}

func checkItems(list *ChildList, m gitlocal.Manifest) error {
	stale := operationError(model.ErrorStaleInput, nil)
	if list == nil || list.Round != m.Round || len(m.Items) == 0 {
		return stale
	}
	byID := map[model.ID]ChildResult{}
	for _, x := range list.Items {
		byID[x.Task] = x
	}
	if len(m.Items)+len(m.Data) != len(byID) {
		return stale
	}
	for _, d := range m.Data {
		x, ok := byID[d.Task]
		if !ok || x.Head != "" || d.Result != x.Result || d.Version != x.Version || d.Input != x.Input || !slices.Equal(d.Requires, x.Requires) {
			return stale
		}
		delete(byID, d.Task)
	}
	for _, item := range m.Items {
		x, ok := byID[item.Task]
		delete(byID, item.Task)
		if !ok || x.Head == "" || item.Result != x.Result || item.Version != x.Version || item.Input != x.Input || item.Base != x.Base || item.Head != x.Head || !slices.Equal(item.Requires, x.Requires) {
			return stale
		}
	}
	return nil
}

func invalidateAcceptance(ctx context.Context, tx *sql.Tx, owner, parent model.ID) error {
	if _, e := tx.ExecContext(ctx, `UPDATE child_acceptances SET invalidated_at=now() WHERE owner_id=$1 AND parent_task_id=$2 AND invalidated_at IS NULL`, owner, parent); e != nil {
		return e
	}
	_, e := tx.ExecContext(ctx, `UPDATE integrations SET status='superseded' WHERE owner_id=$1 AND parent_task_id=$2 AND status<>'superseded'`, owner, parent)
	return e
}

func resetParent(ctx context.Context, tx *sql.Tx, a A3A4Actor) error {
	var parent, round model.ID
	var status string
	e := tx.QueryRowContext(ctx, `SELECT p.task_id,p.round_id,p.status FROM tasks c JOIN tasks p ON p.owner_id=c.owner_id AND p.task_id=c.parent_task_id AND p.workflow_id=c.workflow_id AND p.round_id=c.round_id WHERE c.owner_id=$1 AND c.task_id=$2`, a.OwnerID, a.TaskID).Scan(&parent, &round, &status)
	if errors.Is(e, sql.ErrNoRows) {
		var child bool
		if e = tx.QueryRowContext(ctx, "SELECT parent_task_id IS NOT NULL FROM tasks WHERE owner_id=$1 AND task_id=$2", a.OwnerID, a.TaskID).Scan(&child); e != nil {
			return e
		}
		if child {
			return operationError(model.ErrorStaleInput, nil)
		}
		return invalidateAcceptance(ctx, tx, a.OwnerID, a.TaskID)
	}
	if e != nil {
		return e
	}
	if status == "succeeded" || status == "cancelled" || status == "failed" {
		return operationError(model.ErrorConflict, nil)
	}
	if e = invalidateAcceptance(ctx, tx, a.OwnerID, parent); e != nil {
		return e
	}
	if e = retireExecution(ctx, tx, a.OwnerID, parent); e != nil {
		return e
	}
	if _, e = tx.ExecContext(ctx, `UPDATE tasks SET status='waiting_children',active_lease_id=NULL,current_dispatch_id=NULL,current_dispatch_generation=NULL WHERE owner_id=$1 AND task_id=$2`, a.OwnerID, parent); e != nil {
		return e
	}
	if _, e = tx.ExecContext(ctx, `UPDATE parent_yields SET status='waiting' WHERE owner_id=$1 AND parent_task_id=$2 AND round_id=$3 AND status='ready'`, a.OwnerID, parent, round); e != nil {
		return e
	}
	if _, e = tx.ExecContext(ctx, `INSERT INTO parent_yields(owner_id,parent_task_id,parent_generation,round_id,yield_no,expand_receipt,status)
 SELECT owner_id,parent_task_id,parent_generation,round_id,yield_no+1,expand_receipt,'waiting' FROM parent_yields y WHERE owner_id=$1 AND parent_task_id=$2 AND round_id=$3 AND status='consumed' AND NOT EXISTS(SELECT FROM parent_yields z WHERE z.owner_id=y.owner_id AND z.round_id=y.round_id AND z.yield_no>y.yield_no)`, a.OwnerID, parent, round); e != nil {
		return e
	}
	_, e = tx.ExecContext(ctx, `UPDATE tasks SET status='ready' WHERE owner_id=$1 AND task_id=$2 AND NOT EXISTS(SELECT FROM task_edges WHERE owner_id=$1 AND child_task_id=$2)`, a.OwnerID, a.TaskID)
	return e
}
