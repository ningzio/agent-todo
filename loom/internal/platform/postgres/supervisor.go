package postgres

import (
	"context"
	"database/sql"
	"encoding/json"

	"github.com/ningzio/agent-todo/loom/model"
)

// Supervisor is a host-only port. The caller supplies a lookup reference,
// never the observation that authorizes release.
type Supervisor interface {
	Observe(context.Context, string) (ProcessFact, error)
}
type ProcessFact struct {
	Operation, Reference, Epoch, ProcessTree, QueueDrain string
	Allocation                                           Allocation
	Lease                                                model.ID `json:",omitempty"`
}

func (s *A3A4Store) fact(ctx context.Context, op, ref string) (ProcessFact, error) {
	if s.Supervisor != nil && ref != "" {
		f, e := s.Supervisor.Observe(ctx, ref)
		if e == nil && f.Reference == ref && f.Operation == op && f.Epoch != "" && f.ProcessTree != "" && (op == "exit" || f.QueueDrain != "") {
			return f, nil
		}
	}
	return ProcessFact{}, operationError(model.ErrorBlocked, nil)
}

func recordFact(ctx context.Context, tx *sql.Tx, f ProcessFact) error {
	raw, err := json.Marshal(f)
	if err != nil {
		return err
	}
	r, err := tx.ExecContext(ctx, `INSERT INTO supervisor_facts(owner_id,evidence_ref,operation,observation)
 SELECT owner_id,$2,$3,$4 FROM event_counters WHERE owner_id=$1 AND stream_id='root' AND recovery_epoch=$5`, f.Allocation.Owner, f.Reference, f.Operation, raw, f.Epoch)
	if err != nil {
		return err
	}
	return requireOneRow(r, "supervisor fact")
}

// RegisterDomain permanently restricts the physical pool to one owner.
func (s *A3A4Store) RegisterDomain(ctx context.Context, owner model.ID, domain, proof string) error {
	if domain == "" || proof == "" {
		return operationError(model.ErrorInvalidArgument, nil)
	}
	r, e := s.db.ExecContext(ctx, `INSERT INTO resource_owners(owner_id,resource_domain,isolation_ref) VALUES($1,$2,$3)
 ON CONFLICT(resource_domain) DO UPDATE SET isolation_ref=excluded.isolation_ref WHERE resource_owners.owner_id=excluded.owner_id AND resource_owners.isolation_ref=excluded.isolation_ref`, owner, domain, proof)
	if e != nil {
		return e
	}
	return requireOneRow(r, "exclusive physical domain")
}
