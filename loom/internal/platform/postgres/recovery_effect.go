package postgres

import (
	"context"
	"crypto/sha256"
	"fmt"

	"github.com/ningzio/agent-todo/loom/model"
)

type ExternalRecord struct {
	Window            RecoveryWindow
	Attempt, Artifact model.ID
	Intent            GitIntent
	Version, Provider string
}
type Observation struct {
	Tip   string
	Usage *int64
	Blob  []byte
}

// RecoverEffect has no write connector. It records observed facts only.
// Account is independently idempotent via the request status and usage total.
func (s *A3A4Store) RecoverEffect(ctx context.Context, r ExternalRecord, o Observation) error {
	w, x := r.Window, r.Intent
	entries, e := s.coverage(ctx, w)
	if e != nil {
		return e
	}
	var issue, usage bool
	for _, v := range entries {
		if v.Kind == "issue" && v.SemanticID == string(x.ID) && string(v.Facts) == string(mustIntent(x)) {
			issue = true
		}
		if v.Kind == "usage" && o.Usage != nil {
			_, want, _ := digestJSON([]any{r.Attempt, *o.Usage, true, r.Provider})
			usage = usage || string(v.Facts) == string(want)
		}
	}
	if !issue || !usage {
		return operationError(model.ErrorBlocked, nil)
	}
	if o.Tip == "" || o.Tip != x.Next || x.Next == x.Old || o.Usage == nil || *o.Usage < 0 || o.Blob == nil || r.Provider == "" {
		return operationError(model.ErrorBlocked, nil)
	}
	tx, e := beginA3A4(ctx, s.db)
	if e != nil {
		return e
	}
	defer rollbackA3A4(tx)
	if e = w.validate(ctx, tx); e != nil {
		return e
	}
	var verified bool
	e = tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT FROM artifacts b JOIN event_counters c USING(owner_id) JOIN attempts a USING(owner_id)
 WHERE b.owner_id=$1 AND b.artifact_id=$2 AND b.immutable_version=$3 AND b.size_bytes=$4 AND b.sha256=$5 AND b.status='verified'
 AND c.recovery_epoch=$6 AND c.stream_id='root' AND a.attempt_id=$7 AND a.fence=$8)`, w.Owner, r.Artifact, r.Version, len(o.Blob), fmt.Sprintf("%x", sha256.Sum256(o.Blob)), w.NewEpoch, r.Attempt, x.Fence).Scan(&verified)
	if e != nil {
		return e
	}
	if !verified {
		return operationError(model.ErrorBlocked, nil)
	}
	key, _, e := digestJSON(r)
	if e != nil {
		return e
	}
	res, e := tx.ExecContext(ctx, `INSERT INTO effects(owner_id,effect_id,effect_type,target_ref,idempotency_key,execution_generation,expected_old_oid,expected_new_oid,observed_oid,recovery_epoch,fence,round_id,manifest_digest,status,evidence_ref)
 VALUES($1,$2,'git',$3,$4,$5,$6,$7,$7,$8,$9,$10,$11,'confirmed',$12)
 ON CONFLICT(owner_id,effect_id) DO UPDATE SET evidence_ref=excluded.evidence_ref WHERE effects.idempotency_key=excluded.idempotency_key AND effects.observed_oid=excluded.observed_oid`, w.Owner, x.ID, x.Ref, key, x.Generation, x.Old, x.Next, w.OldEpoch, x.Fence, x.Round, x.Manifest, w.AuditRef)
	if e != nil {
		return e
	}
	if e = requireOneRow(res, "observed ref"); e != nil {
		return e
	}
	res, e = tx.ExecContext(ctx, `INSERT INTO usage_updates(owner_id,attempt_id,usage_seq,provider_ref,cumulative_usage) VALUES($1,$2,1,$3,jsonb_build_object('units',$4::bigint))
 ON CONFLICT(owner_id,attempt_id,usage_seq) DO UPDATE SET provider_ref=excluded.provider_ref WHERE usage_updates.provider_ref=excluded.provider_ref AND usage_updates.cumulative_usage=excluded.cumulative_usage`, w.Owner, r.Attempt, r.Provider, *o.Usage)
	if e != nil {
		return e
	}
	if e = requireOneRow(res, "provider evidence"); e != nil {
		return e
	}
	var settled bool
	e = tx.QueryRowContext(ctx, `SELECT status='settled' FROM budget_requests WHERE owner_id=$1 AND attempt_id=$2 AND request_id=$2::uuid::text`, w.Owner, r.Attempt).Scan(&settled)
	if e != nil {
		return e
	}
	if e = tx.Commit(); e != nil {
		return e
	}
	if settled {
		return nil
	}
	return s.Account(ctx, w.Owner, r.Attempt, *o.Usage, true, r.Provider)
}

func mustIntent(x GitIntent) []byte { _, raw, _ := digestJSON(x); return raw }
