package postgres

import (
	"context"
	"database/sql"

	"github.com/ningzio/agent-todo/loom/model"
)

type (
	TaskView struct {
		Revision, Fence int64
		Status, Result  string
	}
	Position struct {
		Owner, Task     model.ID
		Epoch           string
		Fence, Sequence int64
	}
	Notice struct {
		ID       model.ID
		Sequence int64
		Kind     string
	}
	Page struct {
		View   TaskView
		Next   Position
		Events []Notice
	}
)

// Snapshot returns a repeatable task view and ordered notifications from the
// same snapshot. Recheck authorization and the live fence before disclosure.
func (s *A3A4Store) Snapshot(ctx context.Context, a A3A4Actor, after Position, limit int) (Page, error) {
	if limit < 1 || limit > 256 {
		return Page{}, operationError(model.ErrorInvalidArgument, nil)
	}
	if err := s.preflight(a, "assignment.read"); err != nil {
		return Page{}, err
	}
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true})
	if err != nil {
		return Page{}, err
	}
	defer rollbackA3A4(tx)
	var p Page
	if _, err = s.authorize(ctx, tx, a, "assignment.read"); err != nil {
		return Page{}, err
	}
	if err = tx.QueryRowContext(ctx, "SELECT graph_rev FROM workflows WHERE owner_id=$1 AND workflow_id=$2 AND project_id=$3", a.OwnerID, a.WorkflowID, a.ProjectID).Scan(&p.View.Revision); err != nil {
		return Page{}, err
	}
	s.checkpoint("snapshot", nil)
	if err = tx.QueryRowContext(ctx, `SELECT fence,status,coalesce(current_result_id::text,'') FROM tasks WHERE owner_id=$1 AND workflow_id=$2 AND task_id=$3`, a.OwnerID, a.WorkflowID, a.TaskID).Scan(&p.View.Fence, &p.View.Status, &p.View.Result); err != nil {
		return Page{}, err
	}
	p.Next = Position{a.OwnerID, a.TaskID, a.RecoveryEpoch, p.View.Fence, after.Sequence}
	if after.Sequence < 0 || after != (Position{}) && after != p.Next {
		return Page{}, operationError(model.ErrorCursorResetRequired, nil)
	}
	rows, err := tx.QueryContext(ctx, `SELECT event_id,sequence,event_type FROM events WHERE owner_id=$1 AND recovery_epoch=$2 AND stream_id=$3 AND workflow_id=$4 AND task_id=$5 AND sequence>$6 ORDER BY sequence LIMIT $7`, a.OwnerID, a.RecoveryEpoch, rootStreamID, a.WorkflowID, a.TaskID, after.Sequence, limit)
	if err != nil {
		return Page{}, err
	}
	defer func() { _ = rows.Close() }()
	for rows.Next() {
		var n Notice
		if err = rows.Scan(&n.ID, &n.Sequence, &n.Kind); err != nil {
			return Page{}, err
		}
		p.Events = append(p.Events, n)
		p.Next.Sequence = n.Sequence
	}
	if err = rows.Err(); err != nil {
		return Page{}, err
	}
	if err = tx.Commit(); err != nil {
		return Page{}, err
	}
	err = s.protected(ctx, a, "assignment.read", func(live *sql.Tx, _ authSnapshot, _ int64) error {
		var fence int64
		if e := live.QueryRowContext(ctx, "SELECT fence FROM tasks WHERE owner_id=$1 AND workflow_id=$2 AND task_id=$3", a.OwnerID, a.WorkflowID, a.TaskID).Scan(&fence); e != nil {
			return e
		}
		if fence != p.View.Fence {
			return operationError(model.ErrorCursorResetRequired, nil)
		}
		return nil
	})
	if err != nil {
		return Page{}, err
	}
	return p, nil
}
