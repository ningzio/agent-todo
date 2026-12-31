package postgres

import (
	"context"
	"database/sql"
	"strings"

	"github.com/ningzio/agent-todo/loom/model"
)

// RecoveryWindow is supplied by a trusted audit reader outside the restored
// database. Its sealed high-water mark includes isolation of the old primary.
type RecoveryWindow struct {
	Owner                                                model.ID
	Credential                                           model.ID `json:",omitempty"`
	Permit                                               model.ID `json:",omitempty"`
	OldEpoch, NewEpoch, RestoreLSN, ThroughLSN, AuditRef string
	Mark                                                 Watermark
	PrimaryIsolation, ProcessIsolation, WriterIsolation  string
}

func (w RecoveryWindow) validate(ctx context.Context, tx *sql.Tx) error {
	if w.Mark.Count < 1 || w.Mark.Digest == "" || w.PrimaryIsolation == "" || w.ProcessIsolation == "" || w.WriterIsolation == "" || w.NewEpoch == "" || w.NewEpoch == w.OldEpoch || w.OldEpoch == "" || w.RestoreLSN == "" || w.ThroughLSN == "" || w.AuditRef == "" {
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
	if e = orderInvalidation(ctx, tx, owner); e != nil {
		return e
	}
	if _, e = tx.ExecContext(ctx, `INSERT INTO owner_freezes(owner_id,reason) VALUES($1,'restoring') ON CONFLICT DO NOTHING`, owner); e != nil {
		return e
	}
	for _, q := range []string{
		`UPDATE grants SET status='revoked',version=version+1,generation=generation+1 WHERE owner_id=$1`,
		`UPDATE budget_requests SET status='unknown' WHERE owner_id=$1 AND status='reserved'`,
		`UPDATE budget_request_reservations SET status='unknown',unknown_units=reserved_units WHERE owner_id=$1 AND status='reserved'`,
		`UPDATE budget_reservations SET status='unknown',unknown_units=reserved_units WHERE owner_id=$1 AND status='reserved'`,
		`UPDATE auth_guards SET generation=generation+1 WHERE owner_id=$1 AND (auth_scope_key LIKE 'credential/%' OR auth_scope_key LIKE 'grant/%')`,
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

// RecoveryAuthority resolves an independently sealed coverage interval and
// evidence of isolation. No reconciliation command clears the owner freeze.
type RecoveryAuthority interface {
	ResolveWindow(context.Context, string) (RecoveryWindow, error)
}

func (s *A3A4Store) coverage(ctx context.Context, w RecoveryWindow) ([]AuditEntry, error) {
	blocked := operationError(model.ErrorBlocked, nil)
	if s.Recovery == nil {
		return nil, blocked
	}
	verified, e := s.Recovery.ResolveWindow(ctx, w.AuditRef)
	if e != nil || verified != w {
		return nil, blocked
	}
	entries, mark, e := s.journal.scan(nil)
	if e != nil || w.Mark.Count < 1 || mark.Count < w.Mark.Count {
		return nil, blocked
	}
	digest, _, e := digestJSON(entries[w.Mark.Count-1])
	if e != nil || digest != w.Mark.Digest {
		return nil, blocked
	}
	var out []AuditEntry
	for i, r := range entries {
		if r.Owner == w.Owner && r.Epoch == w.OldEpoch {
			if i >= w.Mark.Count {
				return nil, blocked
			}
			out = append(out, r)
		}
	}
	if len(out) == 0 {
		return nil, blocked
	}
	return out, nil
}

func (s *A3A4Store) RestoreDenials(ctx context.Context, w RecoveryWindow) error {
	entries, e := s.coverage(ctx, w)
	if e != nil {
		return e
	}
	tx, e := beginA3A4(ctx, s.db)
	if e != nil {
		return e
	}
	defer rollbackA3A4(tx)
	if e = w.validate(ctx, tx); e != nil {
		return e
	}
	var frozen bool
	if e = tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT FROM owner_freezes JOIN event_counters USING(owner_id) WHERE owner_id=$1 AND stream_id='root' AND recovery_epoch=$2)`, w.Owner, w.NewEpoch).Scan(&frozen); e != nil {
		return e
	}
	if !frozen {
		return operationError(model.ErrorBlocked, nil)
	}
	found := w.Permit == ""
	for _, r := range entries {
		if r.Kind != "permit" || strings.HasPrefix(r.SemanticID, "approval/") {
			continue
		}
		if r.SemanticID == string(w.Permit) {
			found = true
		}
		if _, e = tx.ExecContext(ctx, `INSERT INTO once_use_consumptions(owner_id,permit_id,semantic_scope_key,evidence_ref) VALUES($1,$2,'recovered',$3) ON CONFLICT(owner_id,permit_id) DO NOTHING`, w.Owner, r.SemanticID, w.AuditRef); e != nil {
			return e
		}
	}
	if !found {
		return operationError(model.ErrorBlocked, nil)
	}
	return tx.Commit()
}
