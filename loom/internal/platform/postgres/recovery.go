package postgres

import (
	"context"
	"database/sql"
	"errors"

	"github.com/ningzio/agent-todo/loom/model"
)

// RecoveryWindow is supplied by a trusted audit reader outside the restored
// database. Its sealed high-water mark includes isolation of the old primary.
type RecoveryWindow struct {
	Owner                                                model.ID
	Credential                                           model.ID `json:",omitempty"`
	Permit                                               model.ID `json:",omitempty"`
	OldEpoch, NewEpoch, RestoreLSN, ThroughLSN, AuditRef string
	Isolated                                             bool
}

func (w RecoveryWindow) validate(ctx context.Context, tx *sql.Tx) error {
	if !w.Isolated || w.NewEpoch == "" || w.NewEpoch == w.OldEpoch || w.OldEpoch == "" || w.RestoreLSN == "" || w.ThroughLSN == "" || w.AuditRef == "" {
		return operationError(model.ErrorBlocked, nil)
	}
	var covered bool
	if err := tx.QueryRowContext(ctx, "SELECT $1::pg_lsn <= $2::pg_lsn", w.RestoreLSN, w.ThroughLSN).Scan(&covered); err != nil {
		return err
	}
	if !covered {
		return operationError(model.ErrorBlocked, nil)
	}
	return nil
}

// FreezeOwner runs offline, before reopening any client connections. Disable
// every ceiling and instance, including identities absent from the audit slice.
func (s *A3A4Store) FreezeOwner(ctx context.Context, owner model.ID, oldEpoch, newEpoch string) error {
	if newEpoch == "" || newEpoch == oldEpoch {
		return operationError(model.ErrorBlocked, nil)
	}
	tx, e := beginA3A4(ctx, s.db)
	if e != nil {
		return e
	}
	defer rollbackA3A4(tx)
	for _, q := range []string{
		`UPDATE auth_guards SET generation=generation+1 WHERE owner_id=$1 AND auth_scope_key LIKE 'credential/%'`,
		`UPDATE credential_ceilings SET status='revoked',version=version+1 WHERE owner_id=$1`,
		`UPDATE agent_instances SET status='quarantined' WHERE owner_id=$1`,
		`UPDATE physical_slots SET status='quarantine' WHERE owner_id=$1 AND status='occupied'`,
		`UPDATE leases SET expires_at=now() WHERE owner_id=$1`,
		`UPDATE assignments SET status='revoked' WHERE owner_id=$1 AND status='offered'`,
		`UPDATE subscriptions SET status='unsubscribed',revision=revision+1 WHERE owner_id=$1 AND status='active'`,
		`UPDATE effects SET status='blocked' WHERE owner_id=$1 AND status<>'confirmed'`,
	} {
		if _, e = tx.ExecContext(ctx, q, owner); e != nil {
			return e
		}
	}
	r, e := tx.ExecContext(ctx, `UPDATE event_counters SET recovery_epoch=$3,next_sequence=1 WHERE owner_id=$1 AND recovery_epoch=$2 AND stream_id='root'`, owner, oldEpoch, newEpoch)
	if e != nil {
		return e
	}
	if e = requireOneRow(r, "new recovery epoch"); e != nil {
		return e
	}
	return tx.Commit()
}

func (s *A3A4Store) RestoreDenials(ctx context.Context, w RecoveryWindow) error {
	tx, e := beginA3A4(ctx, s.db)
	if e != nil {
		return e
	}
	defer rollbackA3A4(tx)
	if e = w.validate(ctx, tx); e != nil {
		return e
	}
	var frozen bool
	e = tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT FROM credential_ceilings c JOIN event_counters e USING(owner_id) WHERE owner_id=$1 AND credential_id=$2 AND c.status='revoked' AND e.stream_id='root' AND e.recovery_epoch=$3)`, w.Owner, w.Credential, w.NewEpoch).Scan(&frozen)
	if e != nil {
		return e
	}
	if !frozen {
		return errors.New("restore is not frozen")
	}
	if _, e = tx.ExecContext(ctx, `INSERT INTO once_use_consumptions(owner_id,permit_id,semantic_scope_key,evidence_ref) VALUES($1,$2,'recovered',$3) ON CONFLICT(owner_id,permit_id) DO NOTHING`, w.Owner, w.Permit, w.AuditRef); e != nil {
		return e
	}
	return tx.Commit()
}
