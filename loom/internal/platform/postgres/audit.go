package postgres

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"syscall"
	"time"

	"github.com/ningzio/agent-todo/loom/model"
)

// AuditJournal lives outside the PG restore boundary. The host provisions a
// separate directory once. Never initialize an empty file on a read/restart.
type (
	AuditJournal struct{ Directory string }
	AuditEntry   struct {
		Owner                   model.ID
		Epoch, Kind, SemanticID string
		Facts                   json.RawMessage
		At                      time.Time
		Previous                string
	}
)

type Watermark struct {
	Count  int
	Digest string
}

func CreateJournal(dir string) (*AuditJournal, error) {
	j := &AuditJournal{dir}
	if err := os.Mkdir(dir, 0o700); err != nil {
		return nil, err
	}
	if err := j.write("head", Watermark{}); err != nil {
		return nil, err
	}
	return j, nil
}

// OpenJournal validates and reopens an existing journal or creates an empty
// journal at a path that does not yet exist. An existing but invalid directory
// fails closed so a restart cannot replace or reset the audit history.
func OpenJournal(dir string) (*AuditJournal, error) {
	j := &AuditJournal{Directory: dir}
	if err := os.Mkdir(dir, 0o700); err == nil {
		if err := j.write("head", Watermark{}); err != nil {
			return nil, fmt.Errorf("initialize audit journal: %w", err)
		}
		return j, nil
	} else if !errors.Is(err, os.ErrExist) {
		return nil, err
	}
	info, err := os.Lstat(dir)
	if err != nil {
		return nil, fmt.Errorf("inspect existing audit journal: %w", err)
	}
	if !info.IsDir() || info.Mode()&os.ModeSymlink != 0 {
		return nil, errors.New("existing audit journal path is not a directory")
	}
	if _, _, err := j.scan(nil); err != nil {
		return nil, fmt.Errorf("validate existing audit journal: %w", err)
	}
	return j, nil
}

func (j *AuditJournal) write(name string, v any) error {
	raw, err := json.Marshal(v)
	if err != nil {
		return err
	}
	f, err := os.CreateTemp(j.Directory, "pending")
	if err != nil {
		return err
	}
	defer func() { _ = os.Remove(f.Name()) }()
	_, err = f.Write(raw)
	if err = errors.Join(err, f.Sync(), f.Close()); err != nil {
		return err
	}
	if err = os.Rename(f.Name(), filepath.Join(j.Directory, name)); err != nil {
		return err
	}
	d, err := os.Open(j.Directory)
	if err != nil {
		return err
	}
	return errors.Join(d.Sync(), d.Close())
}

// The head is atomically replaced on every append, so lock a stable inode
// instead. All processes sharing the journal use admission -> directory,
// never the reverse. No PG transaction waits on filesystem I/O.
func (j *AuditJournal) admissionPath(owner model.ID) string {
	return filepath.Join(j.Directory, fmt.Sprintf("admission-%x.lock", sha256.Sum256([]byte(owner))))
}

func (j *AuditJournal) lockAdmission(owner model.ID, mode int) (func(), error) {
	blocked := operationError(model.ErrorBlocked, nil)
	if j == nil {
		return nil, blocked
	}
	f, err := os.OpenFile(j.admissionPath(owner), os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return nil, blocked
	}
	release := func() { _ = f.Close() }
	if syscall.Flock(int(f.Fd()), mode) != nil {
		release()
		return nil, blocked
	}
	return release, nil
}

// Hold a verified denial-free prefix through commit (through CAS for Issue).
// A durable denial needs no PG commit. A writer drops its exclusive file
// lock after fsync, before acquiring any PG guards, even on audit failure.
func (j *AuditJournal) admit(a A3A4Actor, others ...A3A4Actor) (func(), error) {
	release, err := j.lockAdmission(a.OwnerID, syscall.LOCK_SH)
	if err != nil {
		return nil, err
	}
	entries, _, err := j.scan(nil)
	if err == nil {
		err = checkDenials(entries, a)
	}
	for _, other := range others {
		if err != nil {
			break
		}
		if other.OwnerID != a.OwnerID {
			err = operationError(model.ErrorPermissionDenied, nil)
			break
		}
		err = checkDenials(entries, other)
	}
	if err != nil {
		release()
		return nil, err
	}
	return release, nil
}

func (s *A3A4Store) beginAuthorized(ctx context.Context, a A3A4Actor, others ...A3A4Actor) (*sql.Tx, func(), error) {
	// dispatch already holds admission for this actor across the session.
	release := func() {}
	if ctx.Value(issueConnection{}) == nil {
		var err error
		release, err = s.journal.admit(a, others...)
		if err != nil {
			return nil, nil, err
		}
	}
	tx, err := beginA3A4(ctx, s.db)
	if err != nil {
		release()
		return nil, nil, err
	}
	return tx, func() { rollbackA3A4(tx); release() }, nil
}

// Recompute the complete prefix under the same interprocess lock as append.
// A crash between the entry and head sync leaves an orphan and fails closed.
func (j *AuditJournal) scan(add *AuditEntry) ([]AuditEntry, Watermark, error) {
	var entries []AuditEntry
	var mark, want Watermark
	blocked := operationError(model.ErrorBlocked, nil)
	if j == nil {
		return nil, mark, blocked
	}
	if add != nil {
		switch add.Kind {
		case "grant.revoked", "credential.revoked", "session.revoked":
			release, e := j.lockAdmission(add.Owner, syscall.LOCK_EX)
			if e != nil {
				return nil, mark, e
			}
			defer release()
		}
	}
	d, err := os.Open(j.Directory)
	if err != nil {
		return nil, mark, blocked
	}
	defer func() { _ = d.Close() }()
	if syscall.Flock(int(d.Fd()), syscall.LOCK_EX) != nil {
		return nil, mark, blocked
	}
	read := func(name string, v any) error {
		raw, e := os.ReadFile(filepath.Join(j.Directory, name))
		if e != nil {
			return e
		}
		return json.Unmarshal(raw, v)
	}
	if read("head", &want) != nil {
		return nil, mark, blocked
	}
	name := func() string { return fmt.Sprintf("%020d.json", mark.Count+1) }
	for mark.Count < want.Count {
		var r AuditEntry
		if read(name(), &r) != nil || r.Previous != mark.Digest {
			return nil, mark, blocked
		}
		mark.Digest, _, err = digestJSON(r)
		if err != nil {
			return nil, mark, blocked
		}
		mark.Count++
		entries = append(entries, r)
	}
	if _, err = os.Stat(filepath.Join(j.Directory, name())); !errors.Is(err, os.ErrNotExist) || mark != want {
		return nil, mark, blocked
	}
	if add == nil {
		return entries, mark, nil
	}
	for _, r := range entries {
		if r.Owner != add.Owner || r.Kind != add.Kind || r.SemanticID != add.SemanticID {
			continue
		}
		if add.Kind == "permit" || add.Kind == "issue" || add.Kind == "provider" {
			return nil, mark, operationError(model.ErrorConflict, nil)
		}
		if r.Epoch == add.Epoch && string(r.Facts) == string(add.Facts) {
			return entries, mark, nil
		}
	}
	add.At = time.Now().UTC()
	add.Previous = mark.Digest
	if j.write(name(), add) != nil {
		return nil, mark, blocked
	}
	mark.Count++
	mark.Digest, _, err = digestJSON(*add)
	if err != nil || j.write("head", mark) != nil {
		return nil, mark, blocked
	}
	return append(entries, *add), mark, nil
}

func (s *A3A4Store) register(ctx context.Context, owner model.ID, epoch, kind, id string, facts any) error {
	raw, err := json.Marshal(facts)
	if err != nil || id == "" || epoch == "" {
		return operationError(model.ErrorInvalidArgument, nil)
	}
	_, _, err = s.journal.scan(&AuditEntry{Owner: owner, Epoch: epoch, Kind: kind, SemanticID: id, Facts: raw})
	if code, _ := ErrorCode(err); code == model.ErrorBlocked {
		_, e := s.db.ExecContext(context.WithoutCancel(ctx), "INSERT INTO owner_freezes(owner_id,reason) VALUES($1,'audit unavailable') ON CONFLICT DO NOTHING", owner)
		return errors.Join(err, e)
	}
	return err
}

func (s *A3A4Store) admission(ctx context.Context, owner model.ID) error {
	if _, _, err := s.journal.scan(nil); err != nil {
		return err
	}
	var frozen bool
	if err := s.db.QueryRowContext(ctx, "SELECT EXISTS(SELECT FROM owner_freezes WHERE owner_id=$1)", owner).Scan(&frozen); err != nil {
		return err
	}
	if frozen {
		return operationError(model.ErrorBlocked, nil)
	}
	return nil
}

func (s *A3A4Store) ConsumePermit(ctx context.Context, a A3A4Actor, id model.ID, scope, proof string) error {
	if scope == "" || proof == "" || id == "" {
		return operationError(model.ErrorInvalidArgument, nil)
	}
	if err := s.preflight(a, "task.permit"); err != nil {
		return err
	}
	if err := s.protected(ctx, a, "task.permit", func(tx *sql.Tx, _ authSnapshot, _ int64) error { return nil }); err != nil {
		return err
	}
	if err := s.register(ctx, a.OwnerID, a.RecoveryEpoch, "permit", string(id), []any{a, scope, proof}); err != nil {
		return err
	}
	return s.protected(ctx, a, "task.permit", func(tx *sql.Tx, _ authSnapshot, rev int64) error {
		if _, err := tx.ExecContext(ctx, "INSERT INTO once_use_consumptions(owner_id,permit_id,semantic_scope_key,evidence_ref) VALUES($1,$2,$3,$4)", a.OwnerID, id, scope, proof); err != nil {
			return err
		}
		return appendA3A4Event(ctx, tx, a.OwnerID, a.WorkflowID, a.AgentID, a.RecoveryEpoch, "permit.consumed", rev, map[string]any{"task_id": a.TaskID, "permit_id": id, "evidence": proof}, new([]string))
	})
}

// Early rejection only. Admission rechecks the chain under a shared lock.
func (j *AuditJournal) checkAuthority(a A3A4Actor) error {
	entries, _, err := j.scan(nil)
	if err != nil {
		return err
	}
	return checkDenials(entries, a)
}

func checkDenials(entries []AuditEntry, a A3A4Actor) error {
	for _, r := range entries {
		if r.Owner != a.OwnerID || r.Epoch != a.RecoveryEpoch {
			continue
		}
		revoked := false
		switch r.Kind {
		case "grant.revoked":
			revoked = r.SemanticID == fmt.Sprint(a.GrantID, "/", a.GrantVersion) || a.WorkflowGrantID != "" && r.SemanticID == fmt.Sprint(a.WorkflowGrantID, "/", a.WorkflowGrantVersion)
		case "credential.revoked":
			revoked = r.SemanticID == fmt.Sprint(a.CredentialID, "/", a.CredentialVersion)
		case "session.revoked":
			revoked = r.SemanticID == fmt.Sprint(a.TaskID, "/", a.SessionKey, "/", a.SessionVersion)
		}
		if revoked {
			return operationError(model.ErrorAuthorizationChanged, nil)
		}
	}
	return nil
}
