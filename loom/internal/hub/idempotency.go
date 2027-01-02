package hub

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"github.com/ningzio/agent-todo/loom/model"
)

func requestDigest(value any) (string, error) {
	encoded, err := json.Marshal(value)
	if err != nil {
		return "", err
	}
	digest := sha256.Sum256(encoded)
	return hex.EncodeToString(digest[:]), nil
}

// replayIdempotent lets callers return a committed response before validating
// state that the original mutation may have changed. The transaction-level
// beginIdempotent check still serializes concurrent first attempts.
func replayIdempotent(ctx context.Context, db *sql.DB, owner, agent model.ID, operation, key, digest string) (json.RawMessage, bool, error) {
	if strings.TrimSpace(key) == "" || len(key) > 256 || strings.TrimSpace(key) != key {
		return nil, false, ErrForbidden
	}
	var storedDigest string
	var response []byte
	err := db.QueryRowContext(ctx, `SELECT request_digest,response FROM hub_idempotency
WHERE owner_id=$1 AND agent_id=$2 AND operation=$3 AND idempotency_key=$4`, owner, agent, operation, key).Scan(&storedDigest, &response)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, err
	}
	if storedDigest != digest {
		return nil, false, ErrConflict
	}
	if len(response) == 0 || !json.Valid(response) {
		return nil, false, errors.New("idempotency receipt has no committed response")
	}
	return append(json.RawMessage(nil), response...), true, nil
}

// beginIdempotent serializes a keyed mutation through the unique receipt row.
// The row and the domain mutation are committed by the same transaction.
func beginIdempotent(ctx context.Context, tx *sql.Tx, owner, agent model.ID, operation, key, digest string) (json.RawMessage, bool, error) {
	if strings.TrimSpace(key) == "" || len(key) > 256 || strings.TrimSpace(key) != key {
		return nil, false, ErrForbidden
	}
	result, err := tx.ExecContext(ctx, `INSERT INTO hub_idempotency(owner_id,agent_id,operation,idempotency_key,request_digest)
VALUES($1,$2,$3,$4,$5) ON CONFLICT(owner_id,agent_id,operation,idempotency_key) DO NOTHING`, owner, agent, operation, key, digest)
	if err != nil {
		return nil, false, err
	}
	rows, err := result.RowsAffected()
	if err != nil {
		return nil, false, err
	}
	if rows == 1 {
		return nil, false, nil
	}
	var storedDigest string
	var response []byte
	if err := tx.QueryRowContext(ctx, `SELECT request_digest,response FROM hub_idempotency
WHERE owner_id=$1 AND agent_id=$2 AND operation=$3 AND idempotency_key=$4`, owner, agent, operation, key).Scan(&storedDigest, &response); err != nil {
		return nil, false, err
	}
	if storedDigest != digest {
		return nil, false, ErrConflict
	}
	if len(response) == 0 || !json.Valid(response) {
		return nil, false, errors.New("idempotency receipt has no committed response")
	}
	return append(json.RawMessage(nil), response...), true, nil
}

func finishIdempotent(ctx context.Context, tx *sql.Tx, owner, agent model.ID, operation, key string, response any) error {
	encoded, err := json.Marshal(response)
	if err != nil {
		return err
	}
	result, err := tx.ExecContext(ctx, `UPDATE hub_idempotency SET response=$5
WHERE owner_id=$1 AND agent_id=$2 AND operation=$3 AND idempotency_key=$4 AND response IS NULL`, owner, agent, operation, key, encoded)
	if err != nil {
		return err
	}
	rows, err := result.RowsAffected()
	if err != nil {
		return err
	}
	if rows != 1 {
		return fmt.Errorf("idempotency receipt update affected %d rows", rows)
	}
	return nil
}
