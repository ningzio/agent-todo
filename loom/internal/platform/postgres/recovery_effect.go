package postgres

import (
	"context"
	"crypto/sha256"
	"fmt"

	"github.com/ningzio/agent-todo/loom/model"
)

type ExternalRecord struct {
	Window                        RecoveryWindow
	Attempt, Artifact             model.ID
	Intent                        GitIntent
	Version, Provider, Settlement string
}
type Observation struct {
	Tip   string
	Usage *int64
	Blob  []byte
}

// RecoverEffect has no write connector. It records observed facts only.
// Settlement and the observed ref commit together under the recovery freeze.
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
		if v.Kind == "usage" && v.SemanticID == r.Provider && o.Usage != nil {
			_, want, _ := digestJSON([]any{r.Attempt, *o.Usage, true, r.Settlement})
			usage = usage || string(v.Facts) == string(want)
		}
	}
	if !issue || !usage {
		return operationError(model.ErrorBlocked, nil)
	}
	if o.Tip == "" || o.Tip != x.Next || x.Next == x.Old || o.Usage == nil || *o.Usage < 0 || o.Blob == nil || r.Provider == "" || r.Settlement == "" {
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
	e = tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT FROM artifacts b JOIN event_counters c USING(owner_id) JOIN owner_freezes USING(owner_id) JOIN attempts a USING(owner_id) JOIN leases l USING(owner_id,attempt_id,task_id)
 WHERE b.owner_id=$1 AND b.artifact_id=$2 AND b.immutable_version=$3 AND b.size_bytes=$4 AND b.sha256=$5 AND b.status='verified'
 AND c.recovery_epoch=$6 AND c.stream_id='root' AND a.attempt_id=$7 AND a.fence=$8 AND l.lease_id=$9 AND l.fence=a.fence)`, w.Owner, r.Artifact, r.Version, len(o.Blob), fmt.Sprintf("%x", sha256.Sum256(o.Blob)), w.NewEpoch, r.Attempt, x.Fence, x.Lease).Scan(&verified)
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
	res, e := tx.ExecContext(ctx, `INSERT INTO ref_issues(owner_id,effect_id,repository,target_ref,expected_old_oid,issued_at)
 VALUES($1,$2,$3,$4,$5,clock_timestamp()) ON CONFLICT(owner_id,effect_id) DO UPDATE SET issued_at=coalesce(ref_issues.issued_at,excluded.issued_at)
 WHERE ref_issues.repository=excluded.repository AND ref_issues.target_ref=excluded.target_ref AND ref_issues.expected_old_oid=excluded.expected_old_oid`, w.Owner, x.ID, x.Repository, x.Ref, x.Old)
	if e != nil {
		return e
	}
	if e = requireOneRow(res, "recovered issue"); e != nil {
		return e
	}
	res, e = tx.ExecContext(ctx, `INSERT INTO effects(owner_id,effect_id,effect_type,target_ref,idempotency_key,execution_generation,expected_old_oid,expected_new_oid,observed_oid,recovery_epoch,fence,round_id,manifest_digest,status,evidence_ref)
 VALUES($1,$2,'git',$3,$4,$5,$6,$7,$7,$8,$9,$10,$11,'confirmed',$12)
 ON CONFLICT(owner_id,effect_id) DO UPDATE SET evidence_ref=excluded.evidence_ref WHERE effects.idempotency_key=excluded.idempotency_key AND effects.observed_oid=excluded.observed_oid`, w.Owner, x.ID, x.Ref, key, x.Generation, x.Old, x.Next, w.OldEpoch, x.Fence, x.Round, x.Manifest, w.AuditRef)
	if e != nil {
		return e
	}
	if e = requireOneRow(res, "observed ref"); e != nil {
		return e
	}
	var settled, same bool
	e = tx.QueryRowContext(ctx, `SELECT status='settled',source_ref IS NOT DISTINCT FROM $4 FROM budget_requests WHERE owner_id=$1 AND attempt_id=$2 AND request_id=$3 FOR UPDATE`, w.Owner, r.Attempt, r.Provider, r.Settlement).Scan(&settled, &same)
	if e != nil {
		return e
	}
	if settled && !same {
		return operationError(model.ErrorConflict, nil)
	}
	if !settled {
		if e = account(ctx, tx, w.Owner, r.Attempt, r.Provider, *o.Usage, true, r.Settlement); e != nil {
			return e
		}
	}
	res, e = tx.ExecContext(ctx, `INSERT INTO usage_updates(owner_id,attempt_id,usage_seq,provider_ref,cumulative_usage)
 SELECT $1,$2,coalesce((SELECT min(usage_seq) FROM usage_updates WHERE owner_id=$1 AND attempt_id=$2 AND provider_ref=$3),(SELECT coalesce(max(usage_seq),0)+1 FROM usage_updates WHERE owner_id=$1 AND attempt_id=$2)),$3,jsonb_build_object('units',$4::bigint)
 ON CONFLICT(owner_id,attempt_id,usage_seq) DO UPDATE SET provider_ref=excluded.provider_ref WHERE usage_updates.provider_ref=excluded.provider_ref AND usage_updates.cumulative_usage=excluded.cumulative_usage`, w.Owner, r.Attempt, r.Provider, *o.Usage)
	if e != nil {
		return e
	}
	if e = requireOneRow(res, "provider evidence"); e != nil {
		return e
	}
	return tx.Commit()
}

func mustIntent(x GitIntent) []byte { _, raw, _ := digestJSON(x); return raw }
