//go:build pg

package postgres

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"reflect"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"

	"github.com/ningzio/agent-todo/loom/internal/store"
	"github.com/ningzio/agent-todo/loom/model"
)

func mustPG(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func fixtureID(t *testing.T) model.ID {
	t.Helper()
	id, err := model.NewID()
	mustPG(t, err)
	return id
}

// Use three real connections. A single-connection pool keeps each contender's
// PID stable so the observer can identify the exact pg_blocking_pids edge.
func fixturePool(t *testing.T) *sql.DB {
	t.Helper()
	dsn := os.Getenv("LOOM_PG_FIXTURE_DSN")
	if dsn == "" {
		dsn = defaultFixtureDSN
	}
	db, err := sql.Open("pgx", dsn)
	mustPG(t, err)
	db.SetMaxOpenConns(1)
	t.Cleanup(func() {
		if err := db.Close(); err != nil {
			t.Error(err)
		}
	})
	return db
}

type pgCase struct {
	t             *testing.T
	ctx           context.Context
	db            *sql.DB
	first, second *A3A4Store
	req           ClaimRequest
	grant         GrantSpec
	cred          CredentialSpec
	session       SessionPermissionSpec
	result        model.ID
}

func (f *pgCase) exec(query string, args ...any) {
	f.t.Helper()
	_, err := f.db.ExecContext(f.ctx, query, args...)
	mustPG(f.t, err)
}

func newPGCase(t *testing.T, db *sql.DB, withGrant bool) *pgCase {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 12*time.Second)
	journal, err := CreateJournal(t.TempDir() + "/journal")
	mustPG(t, err)
	first, err := NewA3A4Store(fixturePool(t), journal)
	mustPG(t, err)
	second, err := NewA3A4Store(fixturePool(t), journal)
	mustPG(t, err)
	first.Supervisor = &fixtureSupervisor{map[string]ProcessFact{}}
	second.Supervisor = first.Supervisor
	t.Cleanup(cancel)
	id := func() model.ID { return fixtureID(t) }
	scopes := []string{"task.cancel", "task.permit", "task.reconcile", "grant.revoke", "task.claim", "task.start", "task.renew", "task.progress", "task.submit", "task.effect", "assignment.read", "assignment.subscribe", "task.expand", "task.rework", "task.unblock", "graph.edit"}
	a := A3A4Actor{
		OwnerID: id(), ProjectID: id(), WorkflowID: id(), TaskID: id(), AgentID: id(), InstanceID: id(), InstanceGeneration: 1,
		CredentialID: id(), CredentialVersion: 1, GrantID: id(), GrantVersion: 1, SessionKey: "session-1", SessionVersion: 1, RecoveryEpoch: "fixture", OuterScopes: scopes,
	}
	f := &pgCase{
		t: t, ctx: ctx, db: db, first: first, second: second, result: id(),
		req:     ClaimRequest{Actor: a, DispatchID: id(), LeaseID: id(), AttemptID: id(), LaunchID: id(), IdempotencyKey: "claim-key", SlotID: "one", LeaseTTL: time.Minute},
		grant:   GrantSpec{OwnerID: a.OwnerID, ProjectID: a.ProjectID, GrantID: a.GrantID, AgentID: a.AgentID, ActorID: a.OwnerID, Actions: scopes, RecoveryEpoch: a.RecoveryEpoch},
		cred:    CredentialSpec{OwnerID: a.OwnerID, CredentialID: a.CredentialID, SubjectKey: subjectKey(a.AgentID), Scopes: scopes, ActorID: a.OwnerID, RecoveryEpoch: a.RecoveryEpoch},
		session: SessionPermissionSpec{OwnerID: a.OwnerID, TaskID: a.TaskID, AgentID: a.AgentID, InstanceID: a.InstanceID, InstanceGeneration: 1, SessionKey: a.SessionKey, Scopes: scopes, ActorID: a.OwnerID, RecoveryEpoch: a.RecoveryEpoch},
	}
	f.exec("INSERT INTO agents(owner_id,agent_id,display_name,status) VALUES($1,$2,'fixture','active')", a.OwnerID, a.AgentID)
	f.exec("INSERT INTO agent_cards(owner_id,agent_id,card_version,name,skills,capabilities,slot_capacity) VALUES($1,$2,1,'fixture','[]','{}',2)", a.OwnerID, a.AgentID)
	f.exec("INSERT INTO workflows(owner_id,workflow_id,project_id,status) VALUES($1,$2,$3,'running')", a.OwnerID, a.WorkflowID, a.ProjectID)
	f.exec("INSERT INTO tasks(owner_id,task_id,workflow_id,status,definition_rev,current_dispatch_id,current_dispatch_generation) VALUES($1,$2,$3,'ready',1,$4,1)", a.OwnerID, a.TaskID, a.WorkflowID, f.req.DispatchID)
	needs := []BudgetNeed{{"task", a.TaskID, "test", 3}, {"project", a.ProjectID, "test", 3}, {"owner", a.OwnerID, "test", 3}, {"workflow", a.WorkflowID, "test", 3}}
	raw, err := json.Marshal(needs)
	mustPG(t, err)
	f.exec("INSERT INTO task_defs(owner_id,task_id,workflow_id,definition_rev,task_type,brief,acceptance,budget) VALUES($1,$2,$3,1,'fixture','{}','{}',$4)", a.OwnerID, a.TaskID, a.WorkflowID, raw)
	for _, n := range needs {
		f.exec("INSERT INTO budget_ledgers(owner_id,scope_type,scope_id,period_key,limit_units) VALUES($1,$2,$3,'test',30)", a.OwnerID, n.ScopeType, n.ScopeID)
	}
	binding, err := json.Marshal(assignmentAuthorization{SessionVersion: 1, GrantID: a.GrantID, GrantVersion: 1, CredentialID: a.CredentialID, CredentialVersion: 1})
	mustPG(t, err)
	f.exec(`INSERT INTO assignments(owner_id,dispatch_id,project_id,workflow_id,task_id,generation,graph_rev,agent_id,instance_binding_key,recovery_epoch,dispatch_expires_at,status,authorization_binding)
 VALUES($1,$2,$3,$4,$5,1,1,$6,'unbound','fixture',now()+interval '10 minutes','offered',$7)`, a.OwnerID, f.req.DispatchID, a.ProjectID, a.WorkflowID, a.TaskID, a.AgentID, binding)
	_, _, err = first.SetCredentialCeiling(ctx, f.cred)
	mustPG(t, err)
	f.instance(f.session, f.req.SlotID)
	if withGrant {
		_, err = first.CreateGrant(ctx, f.grant)
		mustPG(t, err)
	}
	return f
}

func (f *pgCase) instance(s SessionPermissionSpec, slot string) {
	mustPG(f.t, f.first.RegisterDomain(f.ctx, s.OwnerID, string(s.OwnerID), "isolated fixture"))
	f.exec("INSERT INTO agent_instances(owner_id,agent_id,instance_id,generation,status,resource_domain) VALUES($1,$2,$3,1,'active',$1::uuid::text)", s.OwnerID, s.AgentID, s.InstanceID)
	f.exec("INSERT INTO physical_slots(owner_id,resource_domain,slot_id,status) VALUES($1,$1::uuid::text,$2,'free')", s.OwnerID, slot)
	_, _, err := f.first.SetTaskSessionPermissions(f.ctx, s)
	mustPG(f.t, err)
}

type readings struct {
	Grants, ActiveGrants, GrantV, Generation, GuardRows, GuardV, CredentialV, SessionV                          int
	Attempts, Leases, Effective, Slots, Requests, Totals, Shares, Units, Receipts, Results, ActiveSubscriptions int
}

func (f *pgCase) read(label string) readings {
	f.t.Helper()
	a := f.req.Actor
	var r readings
	err := f.db.QueryRowContext(f.ctx, `SELECT
 (SELECT count(*) FROM grants WHERE owner_id=$1 AND workflow_id IS NULL AND project_id=$5 AND grant_id=$6),
 (SELECT count(*) FROM grants WHERE owner_id=$1 AND workflow_id IS NULL AND project_id=$5 AND grant_id=$6 AND status='active'),
 (SELECT coalesce(max(version),0) FROM grants WHERE owner_id=$1 AND workflow_id IS NULL AND project_id=$5 AND grant_id=$6),
 (SELECT coalesce(max(generation),0) FROM grants WHERE owner_id=$1 AND workflow_id IS NULL AND project_id=$5 AND grant_id=$6),
 (SELECT count(*) FROM auth_guards WHERE owner_id=$1 AND auth_scope_key=$2),
 (SELECT coalesce(max(generation),0) FROM auth_guards WHERE owner_id=$1 AND auth_scope_key=$2),
 (SELECT version FROM credential_ceilings WHERE owner_id=$1 AND credential_id=$3),
 (SELECT version FROM task_session_permissions WHERE owner_id=$1 AND session_key=$4),
 (SELECT count(*) FROM attempts WHERE owner_id=$1),(SELECT count(*) FROM leases WHERE owner_id=$1),
 (SELECT count(*) FROM leases l JOIN tasks t USING(owner_id,task_id)
 JOIN grants g ON g.owner_id=l.owner_id AND g.grant_id::text=l.permission_ceiling->>'grant_id'
 JOIN credential_ceilings c ON c.owner_id=l.owner_id AND c.credential_id=l.credential_id
 JOIN task_session_permissions s ON s.owner_id=l.owner_id AND s.task_id=l.task_id AND s.session_key=l.permission_ceiling->>'session_key'
 JOIN agent_instances i ON i.owner_id=l.owner_id AND i.instance_id=l.instance_id AND i.generation=l.instance_generation
 WHERE l.owner_id=$1 AND t.active_lease_id=l.lease_id AND t.fence=l.fence AND l.expires_at>clock_timestamp()
 AND g.status='active' AND c.status='active' AND s.status='active' AND g.version::text=l.permission_ceiling->>'grant_version'
 AND c.version::text=l.permission_ceiling->>'credential_version' AND s.version::text=l.permission_ceiling->>'session_version'),
 (SELECT count(*) FROM physical_slots WHERE owner_id=$1 AND status IN ('occupied','quarantine')),
 (SELECT count(*) FROM budget_requests WHERE owner_id=$1 AND requested_units=3 AND status='reserved'),
 (SELECT count(*) FROM budget_reservations WHERE owner_id=$1 AND reserved_units=3 AND status='reserved'),
 (SELECT count(*) FROM budget_request_reservations WHERE owner_id=$1 AND reserved_units=3 AND status='reserved'),
 (SELECT sum(reserved_units) FROM budget_ledgers WHERE owner_id=$1),
 (SELECT count(*) FROM command_receipts WHERE owner_id=$1),(SELECT count(*) FROM results WHERE owner_id=$1 AND status='succeeded'),
 (SELECT count(*) FROM subscriptions WHERE owner_id=$1 AND status='active')`, a.OwnerID, grantGuardKey(subjectKey(a.AgentID), projectScope(a.ProjectID)), a.CredentialID, a.SessionKey, a.ProjectID, a.GrantID).
		Scan(&r.Grants, &r.ActiveGrants, &r.GrantV, &r.Generation, &r.GuardRows, &r.GuardV, &r.CredentialV, &r.SessionV, &r.Attempts, &r.Leases, &r.Effective, &r.Slots, &r.Requests, &r.Totals, &r.Shares, &r.Units, &r.Receipts, &r.Results, &r.ActiveSubscriptions)
	mustPG(f.t, err)
	f.t.Logf("%s %+v", label, r)
	if r.Grants > 1 || r.GuardRows > 1 || r.GrantV != r.Generation || r.GuardV != r.GrantV || r.Leases > 1 || r.Leases != r.Attempts || r.Slots > r.Leases || r.Leases != r.Requests || r.Totals != 4*r.Leases || r.Shares != r.Totals || r.Units != 3*r.Totals {
		f.t.Fatal("inconsistent grant or reservations")
	}
	return r
}

// Verify observed acquisition order against the frozen P0-2b comparator.
func (f *pgCase) trace(label string, trace []string) {
	f.t.Helper()
	kinds := make([]string, 0, len(trace))
	var previous store.LockKey
	for i, item := range trace {
		name, key, _ := strings.Cut(item, "/")
		kinds = append(kinds, name)
		kind := store.LockKind(name)
		switch name {
		case "authorization_guard":
			kind = store.LockKindAuthorization
			kinds[i] += "/" + strings.Split(key, "/")[0]
		case "agent", "agent_instance":
			kind = store.LockKindAgentInstance
			key = name + "/" + key
		case "attempt", "lease":
			kind = store.LockKindObject
			key = item
		case "budget":
			kinds[i] += "/" + strings.Split(key, "/")[0]
		}
		current, err := store.NewLockKey(f.req.Actor.OwnerID, kind, key)
		mustPG(f.t, err)
		if i > 0 && store.CompareLockKeys(previous, current) >= 0 {
			f.t.Fatalf("lock order %v", trace)
		}
		previous = current
	}
	f.t.Logf("%s locks=%v", label, kinds)
}

func (f *pgCase) reject(label string, err error, want model.ErrorCode, reply any) {
	f.t.Helper()
	var op *OperationError
	if !errors.As(err, &op) || op.Code != want || reply != nil && !reflect.ValueOf(reply).IsZero() {
		f.t.Fatalf("%s got %v reply=%+v want %s + zero", label, err, reply, want)
	}
	f.trace(label+" error="+string(op.Code)+" reply=zero", op.LockTrace)
}

func (f *pgCase) claim(start bool) {
	f.t.Helper()
	got, err := f.first.Claim(f.ctx, f.req)
	mustPG(f.t, err)
	if got.LeaseID != f.req.LeaseID || got.Replayed {
		f.t.Fatal("bad claim")
	}
	f.trace("claim", got.LockTrace)
	if start {
		res, err := f.first.StartAttempt(f.ctx, f.req.Actor, f.req.LeaseID, "start")
		mustPG(f.t, err)
		f.trace("start", res.LockTrace)
	}
}

type outcome[T any] struct {
	value T
	err   error
}

func asyncPG[T any](fn func() (T, error)) <-chan outcome[T] {
	ch := make(chan outcome[T], 1)
	go func() { v, err := fn(); ch <- outcome[T]{v, err} }()
	return ch
}

type receiptQueryCounter struct {
	tx         *sql.Tx
	statements int
}

func (counter *receiptQueryCounter) QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row {
	counter.statements++
	return counter.tx.QueryRowContext(ctx, query, args...)
}

func (f *pgCase) pause(point string) (<-chan []string, func()) {
	reached := make(chan []string, 1)
	release := make(chan struct{})
	f.first.observe = func(at string, trace []string) {
		if at == point {
			reached <- trace
			select {
			case <-release:
			case <-f.ctx.Done():
			}
		}
	}
	return reached, func() { close(release) }
}

func awaitPause[T any](f *pgCase, reached <-chan []string, done <-chan outcome[T]) {
	f.t.Helper()
	select {
	case trace := <-reached:
		f.trace("paused", trace)
	case result := <-done:
		f.t.Fatalf("returned before barrier: %+v", result)
	case <-f.ctx.Done():
		f.t.Fatal(f.ctx.Err())
	}
}

func (f *pgCase) pid(s *A3A4Store) int {
	var pid int
	mustPG(f.t, s.db.QueryRowContext(f.ctx, "SELECT pg_backend_pid()").Scan(&pid))
	return pid
}

func (f *pgCase) blocked(holder, waiter int, table string) {
	f.t.Helper()
	for {
		var waiting bool
		mustPG(f.t, f.db.QueryRowContext(f.ctx, `SELECT EXISTS(SELECT 1 FROM pg_stat_activity WHERE pid=$1
   AND wait_event_type='Lock' AND $2=ANY(pg_blocking_pids(pid)) AND position($3 in query)>0)`, waiter, holder, table).Scan(&waiting))
		if waiting {
			f.t.Logf("PostgreSQL Lock waiter=%d blocked_by=%d table=%s", waiter, holder, table)
			return
		}
	}
}

func (f *pgCase) revoke(kind string) ([]string, error) {
	a := f.req.Actor
	if kind == "grant" {
		g, err := f.second.RevokeGrant(f.ctx, a.OwnerID, a.GrantID, a.OwnerID, a.RecoveryEpoch, 1)
		return g.LockTrace, err
	}
	spec := f.cred
	spec.ExpectedVersion = 1
	if kind == "PAT" {
		spec.Status = "revoked"
	} else {
		spec.Scopes = []string{"project.view"}
	}
	_, trace, err := f.second.SetCredentialCeiling(f.ctx, spec)
	return trace, err
}

func (f *pgCase) business(s *A3A4Store, command string) (model.ID, error) {
	if command == "claim" {
		got, err := s.Claim(f.ctx, f.req)
		if err != nil && !reflect.ValueOf(got).IsZero() {
			return "", fmt.Errorf("failed claim leaked reply")
		}
		return got.LeaseID, err
	}
	return s.SubmitResult(f.ctx, f.req.Actor, f.req.LeaseID, f.result, "submit", json.RawMessage(`{"answer":42}`))
}

func (f *pgCase) denyContinuation(a A3A4Actor) {
	l := f.req.LeaseID
	s := f.second
	req := f.req
	req.Actor = a
	claim, err := s.Claim(f.ctx, req)
	f.reject("old claim command replay", err, model.ErrorAuthorizationChanged, claim)
	start, err := s.StartAttempt(f.ctx, a, l, "start")
	f.reject("start", err, model.ErrorAuthorizationChanged, start)
	progress, err := s.ReportProgress(f.ctx, a, l, "progress", 1)
	f.reject("progress", err, model.ErrorAuthorizationChanged, progress)
	renew, err := s.RenewLease(f.ctx, a, l, "renew", time.Minute)
	f.reject("renew", err, model.ErrorAuthorizationChanged, renew)
	result, err := s.SubmitResult(f.ctx, a, l, f.result, "submit", json.RawMessage(`{"answer":42}`))
	f.reject("submit", err, model.ErrorAuthorizationChanged, result)
	f.reject("effect", s.RevalidateEffect(f.ctx, a, l), model.ErrorAuthorizationChanged, nil)
	reply, err := s.ReadReceipt(f.ctx, a, "claim", "dispatch/"+string(f.req.DispatchID), "claim-key")
	f.reject("claim receipt", err, model.ErrorAuthorizationChanged, reply)
}

func (f *pgCase) assertAdmissionHeld() {
	f.t.Helper()
	file, err := os.OpenFile(f.second.journal.admissionPath(f.req.Actor.OwnerID), os.O_RDWR, 0)
	mustPG(f.t, err)
	defer func() { _ = file.Close() }()
	if err = syscall.Flock(int(file.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); !errors.Is(err, syscall.EWOULDBLOCK) {
		f.t.Fatalf("denial not serialized: %v", err)
	}
	f.t.Log("exclusive admission probe blocked")
}

func (f *pgCase) ordering(command, kind string, businessFirst bool) {
	t := f.t
	if command == "submit" {
		f.claim(true)
	}
	before := f.read("before")
	holder, waiter := f.pid(f.first), f.pid(f.second)
	point := "preflight"
	if businessFirst {
		point = command
	}
	reached, resume := f.pause(point)
	done := asyncPG(func() (model.ID, error) { return f.business(f.first, command) })
	awaitPause(f, reached, done)
	revoke := asyncPG(func() ([]string, error) { return f.revoke(kind) })
	if businessFirst {
		if kind == "scope" {
			f.blocked(holder, waiter, "auth_guards")
		} else {
			// Revocations wait before fsync, outside PG. Independently
			// verify both the admission lock and the existing SQL guard.
			f.assertAdmissionHeld()
			a := f.req.Actor
			key := credentialGuardKey(a.CredentialID)
			if kind == "grant" {
				key = grantGuardKey(subjectKey(a.AgentID), projectScope(a.ProjectID))
			}
			_, err := f.db.ExecContext(f.ctx, "SELECT 1 FROM auth_guards WHERE owner_id=$1 AND auth_scope_key=$2 FOR UPDATE NOWAIT", a.OwnerID, key)
			var pgErr *pgconn.PgError
			if !errors.As(err, &pgErr) || pgErr.Code != "55P03" {
				t.Fatalf("exclusive PG guard probe: %v", err)
			}
			t.Log("exclusive PG guard probe blocked", pgErr.Code)
			mustPG(t, f.first.journal.checkAuthority(a))
		}
		resume()
	}
	revoked := <-revoke
	mustPG(t, revoked.err)
	f.trace(kind+" exclusive", revoked.value)
	if !businessFirst {
		resume()
	}
	got := <-done
	if businessFirst {
		mustPG(t, got.err)
		want := f.req.LeaseID
		if command == "submit" {
			want = f.result
		}
		if got.value != want {
			t.Fatal("wrong success")
		}
		f.denyContinuation(f.req.Actor)
		if command == "submit" {
			reply, err := f.second.ReadReceipt(f.ctx, f.req.Actor, "submit", "task/"+string(f.req.Actor.TaskID), "submit")
			f.reject("Result receipt", err, model.ErrorAuthorizationChanged, reply)
		}
		before.Receipts++
		if command == "claim" {
			before.Leases++
		} else {
			before.Results++
		}
	} else {
		f.reject(command, got.err, model.ErrorAuthorizationChanged, got.value)
	}
	var cancellations, claims, submits int
	mustPG(t, f.db.QueryRowContext(f.ctx, `SELECT count(*) FILTER(WHERE w.destination_key='cancel_previous_authorization'),
    count(*) FILTER(WHERE e.event_type='dispatch.claimed'), count(*) FILTER(WHERE e.event_type='result.submitted')
    FROM events e LEFT JOIN wake_outbox w USING(owner_id,event_id) WHERE e.owner_id=$1`, f.req.Actor.OwnerID).Scan(&cancellations, &claims, &submits))
	t.Logf("audit claims=%d submits=%d cancellation hints=%d", claims, submits, cancellations)
	if cancellations != 1 || claims != before.Leases || submits != before.Results {
		t.Fatal("audit mismatch")
	}
	after := f.read("after")
	if after.Leases != before.Leases || after.Effective != 0 || after.Receipts != before.Receipts || after.Results != before.Results || kind == "grant" && (after.GrantV != 2 || after.ActiveGrants != 0) || kind != "grant" && after.CredentialV != 2 {
		t.Fatal("incorrect revoke ordering")
	}
}

func TestPostgresA3A4(t *testing.T) {
	if os.Getenv("LOOM_PG_FIXTURE") != "1" {
		t.Skip("requires the isolated Compose fixture")
	}
	db := fixturePool(t)
	var identity string
	mustPG(t, db.QueryRowContext(t.Context(), "SELECT current_database() || '/' || current_setting('server_version')").Scan(&identity))
	if identity != "loom_test/18.7 (Debian 18.7-1.pgdg12+5)" {
		t.Fatal(identity)
	}
	t.Log(identity)
	mustPG(t, ApplyMigrations(t.Context(), db))
	for _, tc := range []struct {
		name string
		run  func(*pgCase)
	}{
		{"intersection", (*pgCase).intersection},
		{"projectCeiling", (*pgCase).projectCeiling},
		{"sessionBinding", (*pgCase).sessionBinding},
		{"sealed", (*pgCase).sealed},
		{"resultReceipt", (*pgCase).resultReceipt},
		{"dispatchVersion", (*pgCase).dispatchVersion},
		{"rollbackExpired", (*pgCase).rollbackExpired},
		{"missingGrant", (*pgCase).grantRace},
		{"twoInstances", (*pgCase).claimRace},
		{"regrant", (*pgCase).regrant},
		{"replay", (*pgCase).replay},
		{"expired", (*pgCase).expired},
		{"renewDeadline", (*pgCase).renewDeadline},
		{"permissionSubsetReplay", (*pgCase).permissionSubsetReplay},
		{"dispatchGenerationReceipt", (*pgCase).dispatchGenerationReceipt},
		{"receiptShapeIntegrity", (*pgCase).receiptShapeIntegrity},
	} {
		t.Run(tc.name, func(t *testing.T) { tc.run(newPGCase(t, db, tc.name != "missingGrant" && tc.name != "projectCeiling")) })
	}
	for _, kind := range []string{"PAT", "scope", "grant"} {
		for _, command := range []string{"claim", "submit"} {
			for _, first := range []bool{false, true} {
				t.Run(fmt.Sprintf("%s/%s/businessFirst=%t", kind, command, first), func(t *testing.T) { newPGCase(t, db, true).ordering(command, kind, first) })
			}
		}
	}
}

func (f *pgCase) grantRace() {
	t := f.t
	if r := f.read("absent"); r.GuardRows != 0 || r.Grants != 0 {
		t.Fatal("grant already exists")
	}
	denied, err := f.first.Claim(f.ctx, f.req)
	f.reject("absent", err, model.ErrorPermissionDenied, denied)
	if r := f.read("after denied claim"); r.Grants != 0 || r.Leases != 0 {
		t.Fatal("initialization granted access")
	}
	holder, waiter := f.pid(f.first), f.pid(f.second)
	reached, resume := f.pause("grant")
	first := asyncPG(func() (GrantState, error) { return f.first.CreateGrant(f.ctx, f.grant) })
	awaitPause(f, reached, first)
	other := f.grant
	other.GrantID = fixtureID(t)
	second := asyncPG(func() (GrantState, error) { return f.second.CreateGrant(f.ctx, other) })
	f.blocked(holder, waiter, "auth_guards")
	resume()
	winner, loser := <-first, <-second
	mustPG(t, winner.err)
	f.trace("created", winner.value.LockTrace)
	f.reject("different grant ID", loser.err, model.ErrorConflict, loser.value)
	if r := f.read("created once"); r.Grants != 1 || r.ActiveGrants != 1 || r.GuardRows != 1 || r.GuardV != 1 || winner.value.GrantID != f.grant.GrantID {
		t.Fatal("duplicate or wrong grant")
	}
}

func (f *pgCase) claimRace() {
	t := f.t
	r := f.req
	r.Actor.InstanceID = fixtureID(t)
	r.Actor.SessionKey = "session-2"
	r.SlotID = "two"
	r.AttemptID, r.LaunchID, r.LeaseID = fixtureID(t), fixtureID(t), fixtureID(t)
	session := f.session
	session.SessionKey, session.InstanceID = r.Actor.SessionKey, r.Actor.InstanceID
	f.instance(session, r.SlotID)
	// Initialize the optional Workflow guard without a grant. The contenders
	// can then both take shared authorization locks and reach the budget.
	tx, err := beginA3A4(f.ctx, f.db)
	mustPG(t, err)
	defer rollbackA3A4(tx)
	var trace []string
	mustPG(t, lockActor(f.ctx, tx, r.Actor, &trace))
	mustPG(t, tx.Commit())
	f.read("before")
	holder, waiter := f.pid(f.first), f.pid(f.second)
	reached, resume := f.pause("claim")
	first := asyncPG(func() (ClaimResult, error) { return f.first.Claim(f.ctx, f.req) })
	awaitPause(f, reached, first)
	second := asyncPG(func() (ClaimResult, error) { return f.second.Claim(f.ctx, r) })
	f.blocked(holder, waiter, "budget_ledgers")
	if f.read("winner uncommitted").Leases != 0 {
		t.Fatal("dirty read")
	}
	resume()
	winner, loser := <-first, <-second
	mustPG(t, winner.err)
	if winner.value.LeaseID != f.req.LeaseID || winner.value.AttemptID != f.req.AttemptID {
		t.Fatal("wrong winner")
	}
	f.trace("winner", winner.value.LockTrace)
	f.reject("second instance", loser.err, model.ErrorAlreadyClaimed, loser.value)
	reply, err := f.second.ReadReceipt(f.ctx, r.Actor, "claim", "dispatch/"+string(r.DispatchID), r.IdempotencyKey)
	f.reject("second instance receipt", err, model.ErrorNotFound, reply)
	var assigned bool
	mustPG(t, f.db.QueryRowContext(f.ctx, `SELECT EXISTS(SELECT 1 FROM leases l JOIN tasks t USING(owner_id,task_id)
 JOIN assignments a ON a.owner_id=t.owner_id AND a.dispatch_id=t.current_dispatch_id
 JOIN physical_slots s ON s.owner_id=l.owner_id AND s.attempt_id=l.attempt_id
 JOIN budget_requests b ON b.owner_id=l.owner_id AND b.attempt_id=l.attempt_id
 WHERE l.owner_id=$1 AND l.instance_id=$2 AND l.lease_id=$3 AND t.active_lease_id=l.lease_id AND a.claim_lease_id=l.lease_id
 AND s.instance_id=l.instance_id AND s.slot_id='one' AND a.status='claimed')`, r.Actor.OwnerID, f.req.Actor.InstanceID, f.req.LeaseID).Scan(&assigned))
	if after := f.read("after"); !assigned || after.Effective != 1 || after.Receipts != 1 {
		t.Fatal("inconsistent winning pointers")
	}
}

func (f *pgCase) regrant() {
	t := f.t
	a := f.req.Actor
	sub := fixtureID(t)
	f.exec(`INSERT INTO subscriptions(owner_id,subscription_id,binding_key,agent_id,instance_binding_key,filters,revision,expires_at,status,target_ref)
 VALUES($1,$2,'binding',$3,'unbound',jsonb_build_object('authorization_binding',jsonb_build_object('grant_id',$4::text,'grant_version',1)),1,now()+interval '1 hour','active','fixture')`, a.OwnerID, sub, a.AgentID, a.GrantID)
	f.exec("INSERT INTO subscription_bindings(owner_id,binding_key,current_subscription_id,revision) VALUES($1,'binding',$2,1)", a.OwnerID, sub)
	f.claim(true)
	if f.read("active").ActiveSubscriptions != 1 {
		t.Fatal("missing subscription")
	}
	barrier, resume := f.pause("preflight")
	oldReplay := asyncPG(func() (ClaimResult, error) { return f.first.Claim(f.ctx, f.req) })
	awaitPause(f, barrier, oldReplay)
	trace, err := f.revoke("grant")
	mustPG(t, err)
	f.trace("revoked", trace)
	if r := f.read("revoked"); r.GrantV != 2 || r.ActiveGrants != 0 || r.Effective != 0 || r.ActiveSubscriptions != 0 {
		t.Fatal("incomplete revocation")
	}
	other := f.grant
	other.GrantID = fixtureID(t)
	grant, err := f.first.CreateGrant(f.ctx, other)
	f.reject("replacement ID", err, model.ErrorConflict, grant)
	grant, err = f.first.ReauthorizeGrant(f.ctx, a.OwnerID, a.GrantID, a.OwnerID, a.RecoveryEpoch, 1, a.OuterScopes)
	f.reject("stale regrant", err, model.ErrorAuthorizationChanged, grant)
	grant, err = f.first.ReauthorizeGrant(f.ctx, a.OwnerID, a.GrantID, a.OwnerID, a.RecoveryEpoch, 2, a.OuterScopes)
	mustPG(t, err)
	f.trace("regranted", grant.LockTrace)
	resume()
	replayResult := <-oldReplay
	f.reject("claim replay across soft revoke/regrant", replayResult.err, model.ErrorAuthorizationChanged, replayResult.value)
	f.first.observe = nil
	if grant.GrantID != a.GrantID || grant.Version != 3 || grant.Generation != 3 || grant.Guard != 3 {
		t.Fatal("grant reset")
	}
	f.denyContinuation(a)
	a.GrantVersion = 3
	f.denyContinuation(a)
	req := f.req
	req.Actor = a
	reply, err := f.first.Claim(f.ctx, req)
	f.reject("new version old key", err, model.ErrorAuthorizationChanged, reply)
	var ended bool
	mustPG(t, f.db.QueryRowContext(f.ctx, `SELECT s.status='unsubscribed' AND s.revision=2 AND b.revision=2
 FROM subscriptions s JOIN subscription_bindings b USING(owner_id,binding_key) WHERE s.owner_id=$1 AND s.subscription_id=$2`, a.OwnerID, sub).Scan(&ended))
	if r := f.read("regranted"); !ended || r.ActiveSubscriptions != 0 || r.Grants != 1 || r.ActiveGrants != 1 || r.GrantV != 3 || r.Effective != 0 || r.Receipts != 2 {
		t.Fatal("old authority revived")
	}
}

func (f *pgCase) replay() {
	t := f.t
	f.read("before")
	f.claim(false)
	r := f.req
	s := f.first
	scope := "dispatch/" + string(r.DispatchID)

	// Preserve the original dispatch binding while proving receipt isolation
	// between credentials of the same Agent.
	other := f.cred
	other.CredentialID = fixtureID(t)
	other.Scopes = []string{"task.submit"}
	_, _, err := s.SetCredentialCeiling(f.ctx, other)
	mustPG(t, err)
	noClaim := r
	noClaim.Actor.CredentialID = other.CredentialID
	got, err := s.Claim(f.ctx, noClaim)
	f.reject("PAT without claim", err, model.ErrorPermissionDenied, got)
	body, err := s.ReadReceipt(f.ctx, noClaim.Actor, "claim", scope, r.IdempotencyKey)
	f.reject("PAT without claim receipt", err, model.ErrorPermissionDenied, body)

	other.CredentialID = fixtureID(t)
	other.Scopes = []string{"task.claim"}
	_, _, err = s.SetCredentialCeiling(f.ctx, other)
	mustPG(t, err)
	narrow := r
	narrow.Actor.CredentialID = other.CredentialID

	holder, waiter := f.pid(f.first), f.pid(f.second)
	reached, resume := f.pause("claim_receipt")
	broadReplay := asyncPG(func() (ClaimResult, error) { return f.first.Claim(f.ctx, r) })
	awaitPause(f, reached, broadReplay)
	narrowReplay := asyncPG(func() (ClaimResult, error) { return f.second.Claim(f.ctx, narrow) })
	narrowResult := <-narrowReplay
	f.reject("narrow PAT concurrent replay", narrowResult.err, model.ErrorAuthorizationChanged, narrowResult.value)
	concurrentRead := asyncPG(func() (json.RawMessage, error) {
		return f.second.ReadReceipt(f.ctx, r.Actor, "claim", scope, r.IdempotencyKey)
	})
	f.blocked(holder, waiter, "FROM agent_instances")
	resume()
	original := <-broadReplay
	mustPG(t, original.err)
	if !original.value.Replayed || original.value.LeaseID != r.LeaseID {
		t.Fatal("not original lease")
	}
	f.trace("broad replay", original.value.LockTrace)
	readback := <-concurrentRead
	mustPG(t, readback.err)
	var concurrentReceipt ClaimResult
	mustPG(t, json.Unmarshal(readback.value, &concurrentReceipt))
	if concurrentReceipt.LeaseID != r.LeaseID || concurrentReceipt.Replayed {
		t.Fatal("concurrent same-credential receipt mismatch")
	}
	t.Logf("concurrent same-credential receipt lease=%s after instance-lock wait", concurrentReceipt.LeaseID)
	f.first.observe = nil
	body, err = s.ReadReceipt(f.ctx, narrow.Actor, "claim", scope, r.IdempotencyKey)
	f.reject("claim-only PAT receipt", err, model.ErrorNotFound, body)
	got, err = s.Claim(f.ctx, narrow)
	f.reject("claim-only PAT against fixed dispatch", err, model.ErrorAuthorizationChanged, got)

	// Same instance serializes the same key with a different request digest.
	changed := r
	changed.LeaseTTL *= 2
	holder, waiter = f.pid(f.first), f.pid(f.second)
	reached, resume = f.pause("claim_receipt")
	firstDigest := asyncPG(func() (ClaimResult, error) { return f.first.Claim(f.ctx, r) })
	awaitPause(f, reached, firstDigest)
	conflicting := asyncPG(func() (ClaimResult, error) { return f.second.Claim(f.ctx, changed) })
	f.blocked(holder, waiter, "FROM agent_instances")
	resume()
	replay := <-firstDigest
	mustPG(t, replay.err)
	conflict := <-conflicting
	f.reject("concurrent digest", conflict.err, model.ErrorIdempotencyConflict, conflict.value)
	f.first.observe = nil

	body, err = s.ReadReceipt(f.ctx, r.Actor, "claim", scope, r.IdempotencyKey)
	mustPG(t, err)
	var decoded ClaimResult
	mustPG(t, json.Unmarshal(body, &decoded))
	if decoded.LeaseID != r.LeaseID {
		t.Fatal("wrong receipt")
	}

	outerNarrow := r
	outerNarrow.Actor.OuterScopes = []string{permissionTaskClaim}
	got, err = s.Claim(f.ctx, outerNarrow)
	f.reject("outer ceiling reduced", err, model.ErrorAuthorizationChanged, got)
	body, err = s.ReadReceipt(f.ctx, outerNarrow.Actor, "claim", scope, r.IdempotencyKey)
	f.reject("outer ceiling reduced receipt", err, model.ErrorAuthorizationChanged, body)

	// A preflight accepted under credential v1 must not survive a concurrent
	// committed scope reduction to v2.
	reduced := f.cred
	reduced.ExpectedVersion = 1
	reduced.Scopes = []string{"task.claim"}
	reached, resume = f.pause("preflight")
	staleActor := asyncPG(func() (ClaimResult, error) { return f.first.Claim(f.ctx, r) })
	awaitPause(f, reached, staleActor)
	v, trace, err := f.second.SetCredentialCeiling(f.ctx, reduced)
	mustPG(t, err)
	f.trace("ceiling reduced", trace)
	resume()
	stale := <-staleActor
	f.reject("claim after credential downgrade", stale.err, model.ErrorAuthorizationChanged, stale.value)
	f.first.observe = nil
	r.Actor.CredentialVersion = v
	downgradedReplay, err := s.Claim(f.ctx, r)
	f.reject("same PAT downgraded claim replay", err, model.ErrorAuthorizationChanged, downgradedReplay)
	body, err = s.ReadReceipt(f.ctx, r.Actor, "claim", scope, r.IdempotencyKey)
	f.reject("same PAT downgraded receipt", err, model.ErrorAuthorizationChanged, body)
	if after := f.read("after"); after.CredentialV != 2 || after.Receipts != 1 || after.Effective != 0 ||
		after.Leases != 1 || after.Slots != 1 || after.Requests != 1 || after.Totals != 4 || after.Shares != 4 || after.Units != 12 || after.Results != 0 {
		t.Fatal("replay changed state")
	}
}

func (f *pgCase) permissionSubsetReplay() {
	t := f.t
	f.read("before")
	f.claim(false)
	actor := f.req.Actor
	scope := "lease/" + string(f.req.LeaseID)

	startActor := actor
	startActor.OuterScopes = []string{permissionTaskStart}
	start, err := f.first.StartAttempt(f.ctx, startActor, f.req.LeaseID, "subset-start")
	mustPG(t, err)
	startReplay, err := f.first.StartAttempt(f.ctx, startActor, f.req.LeaseID, "subset-start")
	mustPG(t, err)
	startReceipt, err := f.second.ReadReceipt(f.ctx, startActor, "start", scope, "subset-start")
	mustPG(t, err)
	var startRead LeaseCommandResult
	mustPG(t, json.Unmarshal(startReceipt, &startRead))
	if !startReplay.Replayed || startReplay.LeaseID != start.LeaseID || startRead.LeaseID != start.LeaseID || startRead.State != "running" {
		t.Fatal("start receipt did not replay under an allowed scope subset")
	}

	progressActor := actor
	progressActor.OuterScopes = []string{permissionTaskProgress}
	progress, err := f.first.ReportProgress(f.ctx, progressActor, f.req.LeaseID, "subset-progress", 1)
	mustPG(t, err)
	progressReplay, err := f.first.ReportProgress(f.ctx, progressActor, f.req.LeaseID, "subset-progress", 1)
	mustPG(t, err)
	progressReceipt, err := f.second.ReadReceipt(f.ctx, progressActor, "progress", scope, "subset-progress")
	mustPG(t, err)
	var progressRead LeaseCommandResult
	mustPG(t, json.Unmarshal(progressReceipt, &progressRead))
	if !progressReplay.Replayed || progressReplay.Sequence != progress.Sequence || progressRead.Sequence != 1 {
		t.Fatal("progress receipt did not replay under an allowed scope subset")
	}

	renewActor := actor
	renewActor.OuterScopes = []string{permissionTaskRenew}
	renew, err := f.first.RenewLease(f.ctx, renewActor, f.req.LeaseID, "subset-renew", time.Minute)
	mustPG(t, err)
	renewReplay, err := f.first.RenewLease(f.ctx, renewActor, f.req.LeaseID, "subset-renew", time.Minute)
	mustPG(t, err)
	renewReceipt, err := f.second.ReadReceipt(f.ctx, renewActor, "renew", scope, "subset-renew")
	mustPG(t, err)
	var renewRead LeaseCommandResult
	mustPG(t, json.Unmarshal(renewReceipt, &renewRead))
	if !renewReplay.Replayed || !renewReplay.ExpiresAt.Equal(renew.ExpiresAt) || !renewRead.ExpiresAt.Equal(renew.ExpiresAt) {
		t.Fatal("renew receipt did not replay under an allowed scope subset")
	}
	f.trace("subset start", start.LockTrace)
	f.trace("subset progress", progress.LockTrace)
	f.trace("subset renew", renew.LockTrace)
	if after := f.read("subset receipt replay"); after.Leases != 1 || after.Effective != 1 || after.Slots != 1 || after.Requests != 1 ||
		after.Totals != 4 || after.Shares != 4 || after.Units != 12 || after.Receipts != 4 || after.Results != 0 {
		t.Fatal("subset replays changed execution reservations or receipt count")
	}
}

func (f *pgCase) dispatchGenerationReceipt() {
	t := f.t
	f.claim(false)
	a := f.req.Actor
	scope := "dispatch/" + string(f.req.DispatchID)
	for _, scenario := range []struct {
		name string
	}{
		{"pointer_only"},
		{"pointer_null"},
		{"assignment_only"},
		{"pointer_and_assignment"},
	} {
		reached, resume := f.pause("receipt_pre_query")
		pending := asyncPG(func() (json.RawMessage, error) {
			return f.first.ReadReceipt(f.ctx, a, "claim", scope, f.req.IdempotencyKey)
		})
		awaitPause(f, reached, pending)
		switch scenario.name {
		case "pointer_only":
			f.exec("UPDATE tasks SET current_dispatch_generation=2 WHERE owner_id=$1 AND task_id=$2", a.OwnerID, a.TaskID)
		case "pointer_null":
			f.exec("UPDATE tasks SET current_dispatch_generation=NULL WHERE owner_id=$1 AND task_id=$2", a.OwnerID, a.TaskID)
		case "assignment_only":
			f.exec("UPDATE assignments SET generation=2 WHERE owner_id=$1 AND dispatch_id=$2", a.OwnerID, f.req.DispatchID)
		case "pointer_and_assignment":
			tx, err := f.db.BeginTx(f.ctx, nil)
			mustPG(t, err)
			_, err = tx.ExecContext(f.ctx, "UPDATE tasks SET current_dispatch_generation=2 WHERE owner_id=$1 AND task_id=$2", a.OwnerID, a.TaskID)
			mustPG(t, err)
			_, err = tx.ExecContext(f.ctx, "UPDATE assignments SET generation=2 WHERE owner_id=$1 AND dispatch_id=$2", a.OwnerID, f.req.DispatchID)
			mustPG(t, err)
			mustPG(t, tx.Commit())
		default:
			t.Fatalf("unknown dispatch receipt scenario %q", scenario.name)
		}
		resume()
		readback := <-pending
		f.reject(scenario.name+" dispatch receipt snapshot", readback.err, model.ErrorStaleLease, readback.value)
		f.first.observe = nil
		claim, err := f.first.Claim(f.ctx, f.req)
		f.reject(scenario.name+" claim receipt replay", err, model.ErrorStaleLease, claim)

		var taskGeneration int64
		var currentDispatchGeneration, assignmentGeneration sql.NullInt64
		mustPG(t, f.db.QueryRowContext(f.ctx, `SELECT t.generation,t.current_dispatch_generation,d.generation
FROM tasks t JOIN assignments d ON d.owner_id=t.owner_id AND d.dispatch_id=t.current_dispatch_id
WHERE t.owner_id=$1 AND t.task_id=$2`, a.OwnerID, a.TaskID).
			Scan(&taskGeneration, &currentDispatchGeneration, &assignmentGeneration))
		switch scenario.name {
		case "pointer_only":
			if taskGeneration != 1 || !currentDispatchGeneration.Valid || currentDispatchGeneration.Int64 != 2 || !assignmentGeneration.Valid || assignmentGeneration.Int64 != 1 {
				t.Fatalf("pointer-only mismatch not reproduced task=%d pointer=%+v assignment=%+v", taskGeneration, currentDispatchGeneration, assignmentGeneration)
			}
		case "pointer_null":
			if taskGeneration != 1 || currentDispatchGeneration.Valid || !assignmentGeneration.Valid || assignmentGeneration.Int64 != 1 {
				t.Fatalf("null-pointer mismatch not reproduced task=%d pointer=%+v assignment=%+v", taskGeneration, currentDispatchGeneration, assignmentGeneration)
			}
		case "assignment_only":
			if taskGeneration != 1 || !currentDispatchGeneration.Valid || currentDispatchGeneration.Int64 != 1 || !assignmentGeneration.Valid || assignmentGeneration.Int64 != 2 {
				t.Fatalf("assignment-only mismatch not reproduced task=%d pointer=%+v assignment=%+v", taskGeneration, currentDispatchGeneration, assignmentGeneration)
			}
		case "pointer_and_assignment":
			if taskGeneration != 1 || !currentDispatchGeneration.Valid || currentDispatchGeneration.Int64 != 2 || !assignmentGeneration.Valid || assignmentGeneration.Int64 != 2 {
				t.Fatalf("two-field mismatch not reproduced task=%d pointer=%+v assignment=%+v", taskGeneration, currentDispatchGeneration, assignmentGeneration)
			}
		}
		if after := f.read(scenario.name + " dispatch generation mismatch"); after.Leases != 1 || after.Slots != 1 || after.Requests != 1 || after.Receipts != 1 || after.Results != 0 {
			t.Fatal("dispatch generation mismatch changed historical state")
		}
		f.exec("UPDATE tasks SET current_dispatch_generation=1 WHERE owner_id=$1 AND task_id=$2", a.OwnerID, a.TaskID)
		f.exec("UPDATE assignments SET generation=1 WHERE owner_id=$1 AND dispatch_id=$2", a.OwnerID, f.req.DispatchID)
	}
}

func (f *pgCase) receiptShapeIntegrity() {
	t := f.t
	f.claim(false)
	a := f.req.Actor
	_, err := f.first.StartAttempt(f.ctx, a, f.req.LeaseID, "shape-start")
	mustPG(t, err)
	progressKey := "shape-progress"
	_, err = f.first.ReportProgress(f.ctx, a, f.req.LeaseID, progressKey, 1)
	mustPG(t, err)
	var originalCeiling, originalReceipt []byte
	mustPG(t, f.db.QueryRowContext(f.ctx, "SELECT permission_ceiling FROM leases WHERE owner_id=$1 AND lease_id=$2", a.OwnerID, f.req.LeaseID).Scan(&originalCeiling))
	mustPG(t, f.db.QueryRowContext(f.ctx, "SELECT response_payload FROM command_receipts WHERE owner_id=$1 AND operation='progress' AND idempotency_key=$2", a.OwnerID, progressKey).Scan(&originalReceipt))

	for _, scenario := range []struct {
		name string
	}{
		{"non_array_scopes"},
		{"missing_lease_id"},
		{"mismatched_lease_id"},
	} {
		switch scenario.name {
		case "non_array_scopes":
			f.exec(`UPDATE leases SET permission_ceiling=jsonb_set(permission_ceiling,'{scopes}','{"task.progress":false}'::jsonb)
WHERE owner_id=$1 AND lease_id=$2`, a.OwnerID, f.req.LeaseID)
		case "missing_lease_id":
			f.exec("UPDATE command_receipts SET response_payload=response_payload #- '{response,lease_id}' WHERE owner_id=$1 AND operation='progress' AND idempotency_key=$2", a.OwnerID, progressKey)
		case "mismatched_lease_id":
			f.exec("UPDATE command_receipts SET response_payload=jsonb_set(response_payload,'{response,lease_id}',to_jsonb($3::text),false) WHERE owner_id=$1 AND operation='progress' AND idempotency_key=$2", a.OwnerID, progressKey, fixtureID(t))
		default:
			t.Fatalf("unknown receipt shape scenario %q", scenario.name)
		}

		replayed, replayErr := f.first.ReportProgress(f.ctx, a, f.req.LeaseID, progressKey, 1)
		f.reject(scenario.name+" progress receipt replay", replayErr, model.ErrorStaleLease, replayed)
		body, readErr := f.second.ReadReceipt(f.ctx, a, "progress", "lease/"+string(f.req.LeaseID), progressKey)
		f.reject(scenario.name+" progress receipt read", readErr, model.ErrorStaleLease, body)
		var progressSeq int64
		mustPG(t, f.db.QueryRowContext(f.ctx, "SELECT last_progress_seq FROM leases WHERE owner_id=$1 AND lease_id=$2", a.OwnerID, f.req.LeaseID).Scan(&progressSeq))
		if after := f.read(scenario.name); progressSeq != 1 || after.Leases != 1 || after.Slots != 1 || after.Requests != 1 ||
			after.Totals != 4 || after.Shares != 4 || after.Units != 12 || after.Receipts != 3 || after.Results != 0 {
			t.Fatalf("malformed receipt changed state progress=%d readings=%+v", progressSeq, after)
		}
		f.exec("UPDATE leases SET permission_ceiling=$3::jsonb WHERE owner_id=$1 AND lease_id=$2", a.OwnerID, f.req.LeaseID, originalCeiling)
		f.exec("UPDATE command_receipts SET response_payload=$3::jsonb WHERE owner_id=$1 AND operation='progress' AND idempotency_key=$2", a.OwnerID, progressKey, originalReceipt)
	}
}

func (f *pgCase) expired() {
	t := f.t
	f.claim(true)
	s, r := f.first, f.req
	progress, err := s.ReportProgress(f.ctx, r.Actor, r.LeaseID, "p", 1)
	mustPG(t, err)
	f.trace("progress", progress.LockTrace)
	renewed, err := s.RenewLease(f.ctx, r.Actor, r.LeaseID, "renew", time.Minute)
	mustPG(t, err)
	f.trace("renew", renewed.LockTrace)
	mustPG(t, s.RevalidateEffect(f.ctx, r.Actor, r.LeaseID))
	before := f.read("live")
	reached, resume := f.pause("receipt_pre_query")
	pending := asyncPG(func() (json.RawMessage, error) {
		return f.first.ReadReceipt(f.ctx, r.Actor, "claim", "dispatch/"+string(r.DispatchID), r.IdempotencyKey)
	})
	awaitPause(f, reached, pending)
	f.exec("UPDATE leases SET expires_at='2000-01-01 UTC' WHERE owner_id=$1", r.Actor.OwnerID)
	resume()
	expiredReceipt := <-pending
	f.reject("expiry commits before receipt snapshot", expiredReceipt.err, model.ErrorStaleLease, expiredReceipt.value)
	f.first.observe = nil
	got, err := s.Claim(f.ctx, r)
	f.reject("expired claim", err, model.ErrorStaleLease, got)
	renewed, err = s.RenewLease(f.ctx, r.Actor, r.LeaseID, "renew", time.Minute)
	f.reject("expired renewal", err, model.ErrorStaleLease, renewed)
	progress, err = s.ReportProgress(f.ctx, r.Actor, r.LeaseID, "p", 1)
	f.reject("expired progress", err, model.ErrorStaleLease, progress)
	body, err := s.ReadReceipt(f.ctx, r.Actor, "claim", "dispatch/"+string(r.DispatchID), r.IdempotencyKey)
	f.reject("expired receipt", err, model.ErrorStaleLease, body)
	f.reject("expired effect", s.RevalidateEffect(f.ctx, r.Actor, r.LeaseID), model.ErrorStaleLease, nil)
	var unchanged bool
	mustPG(t, f.db.QueryRowContext(f.ctx, "SELECT expires_at='2000-01-01 UTC' AND lease_id=$2 AND last_progress_seq=1 FROM leases WHERE owner_id=$1", r.Actor.OwnerID, r.LeaseID).Scan(&unchanged))
	before.Effective = 0
	if after := f.read("expired"); after != before || !unchanged {
		t.Fatal("expired replay mutated lease")
	}
}

func (f *pgCase) intersection() {
	t := f.t
	s := f.first
	before := f.read("before")
	a := f.req.Actor
	deny := func(label string, actor A3A4Actor, code model.ErrorCode) {
		req := f.req
		req.Actor = actor
		got, err := s.Claim(f.ctx, req)
		f.reject(label, err, code, got)
	}
	missing := a
	missing.CredentialID = fixtureID(t)
	deny("missing credential", missing, model.ErrorPermissionDenied)
	missing = a
	missing.SessionKey = "missing"
	deny("missing session", missing, model.ErrorPermissionDenied)
	missing = a
	missing.InstanceGeneration = 0
	deny("unknown generation", missing, model.ErrorInvalidArgument)
	missing.InstanceGeneration = 2
	deny("different generation", missing, model.ErrorAuthorizationChanged)
	missing = a
	missing.GrantVersion++
	deny("grant version", missing, model.ErrorAuthorizationChanged)
	missing = a
	missing.OuterScopes = []string{"task.start"}
	deny("outer ceiling", missing, model.ErrorPermissionDenied)
	other := f.grant
	other.ProjectID, other.GrantID = fixtureID(t), fixtureID(t)
	_, err := s.CreateGrant(f.ctx, other)
	mustPG(t, err)
	missing = a
	missing.GrantID = other.GrantID
	deny("other project grant", missing, model.ErrorAuthorizationChanged)
	missing.ProjectID = other.ProjectID
	deny("other project dispatch", missing, model.ErrorPermissionDenied)
	wf := f.grant
	wf.WorkflowID = a.WorkflowID
	wf.GrantID = fixtureID(t)
	wf.Actions = []string{"task.start"}
	_, err = s.CreateGrant(f.ctx, wf)
	mustPG(t, err)
	deny("omitted Workflow grant", a, model.ErrorAuthorizationChanged)
	a.WorkflowGrantID = wf.GrantID
	a.WorkflowGrantVersion = 1
	deny("Workflow ceiling", a, model.ErrorPermissionDenied)
	if after := f.read("after"); after != before {
		t.Fatal("unauthorized mutation")
	}
}

func (f *pgCase) sessionBinding() {
	t := f.t
	s := f.first
	a := f.req.Actor
	f.read("before")
	spec := f.session
	spec.ExpectedVersion = 1
	spec.Scopes = []string{"task.submit"}
	version, trace, err := s.SetTaskSessionPermissions(f.ctx, spec)
	mustPG(t, err)
	f.trace("session narrowed", trace)
	req := f.req
	req.Actor.SessionVersion = version
	got, err := s.Claim(f.ctx, req)
	f.reject("session ceiling", err, model.ErrorPermissionDenied, got)
	spec.ExpectedVersion = version
	spec.Scopes = a.OuterScopes
	spec.InstanceID = fixtureID(t)
	version, trace, err = s.SetTaskSessionPermissions(f.ctx, spec)
	mustPG(t, err)
	f.trace("session rebound", trace)
	req.Actor.SessionVersion = version
	got, err = s.Claim(f.ctx, req)
	f.reject("session binding", err, model.ErrorAuthorizationChanged, got)
	if r := f.read("after"); r.Leases != 0 || r.SessionV != 3 || r.Receipts != 0 {
		t.Fatal("session bypass")
	}
}

func (f *pgCase) sealed() {
	t := f.t
	s := f.first
	a := f.req.Actor
	aWithAllScopes := a
	f.req.Actor.OuterScopes = []string{"task.claim", "task.start"}
	f.claim(true)
	before := f.read("sealed")
	f.reject("wider host effect", s.RevalidateEffect(f.ctx, a, f.req.LeaseID), model.ErrorAuthorizationChanged, nil)
	result, err := s.SubmitResult(f.ctx, a, f.req.LeaseID, f.result, "result", json.RawMessage("{}"))
	f.reject("wider host Result", err, model.ErrorAuthorizationChanged, result)
	other := f.session
	other.SessionKey = "different"
	_, _, err = s.SetTaskSessionPermissions(f.ctx, other)
	mustPG(t, err)
	a = f.req.Actor
	a.SessionKey = other.SessionKey
	body, err := s.ReadReceipt(f.ctx, a, "claim", "dispatch/"+string(f.req.DispatchID), "claim-key")
	f.reject("different session same version", err, model.ErrorAuthorizationChanged, body)
	f.exec("UPDATE agent_instances SET generation=2 WHERE owner_id=$1", a.OwnerID)
	body, err = s.ReadReceipt(f.ctx, f.req.Actor, "claim", "dispatch/"+string(f.req.DispatchID), "claim-key")
	f.reject("retired instance receipt", err, model.ErrorAuthorizationChanged, body)
	renewed, err := s.RenewLease(f.ctx, aWithAllScopes, f.req.LeaseID, "renew", time.Minute)
	f.reject("retired instance renew", err, model.ErrorAuthorizationChanged, renewed)
	before.Effective = 0
	if r := f.read("retired"); r != before {
		t.Fatal("sealed ceiling bypass")
	}
}

func (f *pgCase) resultReceipt() {
	t := f.t
	f.claim(true)
	f.read("before")
	id, err := f.business(f.first, "submit")
	mustPG(t, err)
	replay, err := f.business(f.second, "submit")
	mustPG(t, err)
	if id != f.result || replay != id {
		t.Fatal("Result replay mismatch")
	}
	a := f.req.Actor
	body, statements, err := f.readSubmitReceiptWithStatementCount(a)
	mustPG(t, err)
	if statements != 1 || !strings.Contains(string(body), string(id)) {
		t.Fatalf("receipt and current Result were not assembled by one statement: count=%d response=%s", statements, body)
	}
	t.Logf("submit receipt snapshot statements=%d result_id=%s", statements, id)
	got, err := f.second.SubmitResult(f.ctx, a, f.req.LeaseID, f.result, "submit", json.RawMessage(`{"answer":41}`))
	f.reject("Result digest", err, model.ErrorIdempotencyConflict, got)

	// Pause after authorization locking and before the snapshot statement. A
	// committed pointer change must be seen by the same statement that reads
	// the receipt, so the old Result cannot be returned.
	barrier, resume := f.pause("receipt_pre_query")
	staleRead := asyncPG(func() (json.RawMessage, error) {
		return f.first.ReadReceipt(f.ctx, a, "submit", "task/"+string(a.TaskID), "submit")
	})
	awaitPause(f, barrier, staleRead)
	replacementPointer := fixtureID(t)
	f.exec("UPDATE tasks SET current_result_id=$2 WHERE owner_id=$1", a.OwnerID, replacementPointer)
	resume()
	changedView := <-staleRead
	f.reject("pointer changed before receipt snapshot", changedView.err, model.ErrorStaleLease, changedView.value)
	f.first.observe = nil
	var currentPointer model.ID
	mustPG(t, f.db.QueryRowContext(f.ctx, "SELECT current_result_id FROM tasks WHERE owner_id=$1", a.OwnerID).Scan(&currentPointer))
	if currentPointer != replacementPointer {
		t.Fatal("concurrent pointer update missing")
	}
	t.Logf("current Result pointer changed before snapshot old=%s current=%s reply=zero", id, currentPointer)
	if r := f.read("after"); r.Results != 1 || r.Receipts != 3 || r.Effective != 0 {
		t.Fatal("duplicate Result")
	}
}

func (f *pgCase) readSubmitReceiptWithStatementCount(actor A3A4Actor) (json.RawMessage, int, error) {
	if err := f.first.preflight(actor, permissionTaskSubmit); err != nil {
		return nil, 0, err
	}
	tx, err := beginA3A4(f.ctx, f.db)
	if err != nil {
		return nil, 0, err
	}
	defer rollbackA3A4(tx)
	trace := make([]string, 0, 3)
	if err := lockActor(f.ctx, tx, actor, &trace); err != nil {
		return nil, 0, err
	}
	snapshot, err := f.first.authorize(f.ctx, tx, actor, permissionTaskSubmit)
	if err != nil {
		return nil, 0, withLockTrace(err, trace)
	}
	if _, err := lockExecutionIdentity(f.ctx, tx, actor, &trace); err != nil {
		return nil, 0, err
	}
	query := &receiptQueryCounter{tx: tx}
	response, found, err := readCommandReceipt(f.ctx, query, actor, snapshot, "submit", "task/"+string(actor.TaskID), "submit", "", false)
	if err != nil {
		return nil, query.statements, err
	}
	if !found {
		return nil, query.statements, operationError(model.ErrorNotFound, trace)
	}
	if err := commitAuthorized(f.ctx, tx, actor, time.Time{}, "", trace); err != nil {
		return nil, query.statements, err
	}
	return response, query.statements, nil
}

func (f *pgCase) dispatchVersion() {
	t := f.t
	f.read("before")
	a := f.req.Actor
	reached, resume := f.pause("preflight")
	pending := asyncPG(func() (ClaimResult, error) { return f.first.Claim(f.ctx, f.req) })
	awaitPause(f, reached, pending)
	trace, err := f.revoke("grant")
	mustPG(t, err)
	f.trace("revoked", trace)
	g, err := f.first.ReauthorizeGrant(f.ctx, a.OwnerID, a.GrantID, a.OwnerID, a.RecoveryEpoch, 2, a.OuterScopes)
	mustPG(t, err)
	f.trace("regranted", g.LockTrace)
	resume()
	preflightResult := <-pending
	f.reject("claim preflight across revoke/regrant", preflightResult.err, model.ErrorAuthorizationChanged, preflightResult.value)
	f.first.observe = nil
	f.req.Actor.GrantVersion = g.Version
	got, err := f.first.Claim(f.ctx, f.req)
	f.reject("old offer under new grant", err, model.ErrorAuthorizationChanged, got)
	if r := f.read("old offer refused"); r.Leases != 0 || r.Receipts != 0 {
		t.Fatal("offer resurrected")
	}
	// The fixture represents a fresh invitation after the grant change.
	f.exec("UPDATE assignments SET status='superseded' WHERE owner_id=$1", a.OwnerID)
	f.req.DispatchID = fixtureID(t)
	f.req.IdempotencyKey = "new-command"
	f.exec(`INSERT INTO assignments(owner_id,dispatch_id,project_id,workflow_id,task_id,generation,graph_rev,agent_id,instance_binding_key,recovery_epoch,dispatch_expires_at,status,authorization_binding)
 SELECT owner_id,$2,project_id,workflow_id,task_id,generation,graph_rev,agent_id,instance_binding_key,recovery_epoch,dispatch_expires_at,'offered',
 jsonb_set(authorization_binding,'{grant_version}','3') FROM assignments WHERE owner_id=$1`, a.OwnerID, f.req.DispatchID)
	f.exec("UPDATE tasks SET current_dispatch_id=$2 WHERE owner_id=$1", a.OwnerID, f.req.DispatchID)
	f.claim(false)
	if r := f.read("new offer and command"); r.Effective != 1 || r.GrantV != 3 || r.Receipts != 1 {
		t.Fatal("fresh command failed")
	}
}

func (f *pgCase) rollbackExpired() {
	f.read("before")
	f.exec("UPDATE assignments SET dispatch_expires_at='2000-01-01 UTC' WHERE owner_id=$1", f.req.Actor.OwnerID)
	got, err := f.first.Claim(f.ctx, f.req)
	f.reject("expired dispatch", err, model.ErrorStaleDispatch, got)
	var clean bool
	mustPG(f.t, f.db.QueryRowContext(f.ctx, `SELECT NOT EXISTS(SELECT 1 FROM inputs WHERE owner_id=$1)
        AND NOT EXISTS(SELECT 1 FROM events WHERE owner_id=$1 AND event_type='dispatch.claimed')
        AND EXISTS(SELECT 1 FROM assignments WHERE owner_id=$1 AND status='offered' AND claim_lease_id IS NULL)`, f.req.Actor.OwnerID).Scan(&clean))
	if r := f.read("after"); !clean || r.Receipts != 0 || r.Leases != 0 || r.Slots != 0 {
		f.t.Fatal("partial claim")
	}
}

func (f *pgCase) projectCeiling() {
	t := f.t
	f.read("absent")
	limited := f.grant
	limited.Actions = []string{"task.start"}
	project, err := f.first.CreateGrant(f.ctx, limited)
	mustPG(t, err)
	f.trace("project grant", project.LockTrace)
	workflow := f.grant
	workflow.WorkflowID = f.req.Actor.WorkflowID
	workflow.GrantID = fixtureID(t)
	wf, err := f.first.CreateGrant(f.ctx, workflow)
	mustPG(t, err)
	f.trace("Workflow grant", wf.LockTrace)
	f.req.Actor.WorkflowGrantID = wf.GrantID
	f.req.Actor.WorkflowGrantVersion = wf.Version
	got, err := f.first.Claim(f.ctx, f.req)
	f.reject("wide Workflow cannot widen project", err, model.ErrorPermissionDenied, got)
	if r := f.read("after"); r.Leases != 0 || r.Receipts != 0 || r.GrantV != 1 {
		t.Fatal("project ceiling bypass")
	}
}

func (f *pgCase) renewDeadline() {
	t := f.t
	f.claim(true)
	a := f.req.Actor
	var original time.Time
	mustPG(t, f.db.QueryRowContext(f.ctx, "SELECT expires_at FROM leases WHERE owner_id=$1 AND lease_id=$2", a.OwnerID, f.req.LeaseID).Scan(&original))
	reached := make(chan time.Time, 1)
	release := make(chan struct{})
	f.first.observeDeadline = func(point string, deadline time.Time, trace []string) {
		if point == "renew_deadline" {
			f.trace("renew deadline", trace)
			reached <- deadline
			select {
			case <-release:
			case <-f.ctx.Done():
			}
		}
	}
	done := asyncPG(func() (LeaseCommandResult, error) {
		return f.first.RenewLease(f.ctx, a, f.req.LeaseID, "renew-short", 50*time.Millisecond)
	})
	var deadline time.Time
	select {
	case deadline = <-reached:
	case result := <-done:
		t.Fatalf("renew returned before final deadline barrier: %+v", result)
	case <-f.ctx.Done():
		t.Fatal(f.ctx.Err())
	}
	if !deadline.Before(original) {
		t.Fatalf("short renewal deadline %s did not precede existing deadline %s", deadline, original)
	}
	var checkedAt time.Time
	for {
		var elapsed bool
		mustPG(t, f.db.QueryRowContext(f.ctx, "SELECT clock_timestamp(),clock_timestamp()>=$1", deadline).Scan(&checkedAt, &elapsed))
		if elapsed {
			break
		}
		select {
		case <-f.ctx.Done():
			t.Fatal("database clock did not reach the requested renewal deadline")
		default:
		}
	}
	f.t.Logf("renew old_deadline=%s proposed_deadline=%s final_check_observed_at=%s", original.UTC().Format(time.RFC3339Nano), deadline.UTC().Format(time.RFC3339Nano), checkedAt.UTC().Format(time.RFC3339Nano))
	close(release)
	result := <-done
	f.reject("new renewal deadline elapsed", result.err, model.ErrorStaleLease, result.value)
	f.first.observeDeadline = nil
	var stored time.Time
	mustPG(t, f.db.QueryRowContext(f.ctx, "SELECT expires_at FROM leases WHERE owner_id=$1 AND lease_id=$2", a.OwnerID, f.req.LeaseID).Scan(&stored))
	if !stored.Equal(original) {
		t.Fatalf("failed renewal left expiry %s, want original %s", stored, original)
	}
	f.t.Logf("renew rollback stored_deadline=%s receipts=0 events=0", stored.UTC().Format(time.RFC3339Nano))
	var failedReceipt, failedEvent int
	mustPG(t, f.db.QueryRowContext(f.ctx, `SELECT
      (SELECT count(*) FROM command_receipts WHERE owner_id=$1 AND operation='renew' AND idempotency_key='renew-short'),
      (SELECT count(*) FROM events WHERE owner_id=$1 AND event_type='lease.renew')`, a.OwnerID).Scan(&failedReceipt, &failedEvent))
	if failedReceipt != 0 || failedEvent != 0 {
		t.Fatalf("failed renewal persisted receipt/event %d/%d", failedReceipt, failedEvent)
	}
	ok, err := f.first.RenewLease(f.ctx, a, f.req.LeaseID, "renew-normal", time.Minute)
	mustPG(t, err)
	if !ok.ExpiresAt.After(time.Now().Add(30 * time.Second)) {
		t.Fatalf("normal renewal deadline %s", ok.ExpiresAt)
	}
	f.trace("normal renewal", ok.LockTrace)
	var receipts, events int
	mustPG(t, f.db.QueryRowContext(f.ctx, `SELECT
      (SELECT count(*) FROM command_receipts WHERE owner_id=$1 AND operation='renew'),
      (SELECT count(*) FROM events WHERE owner_id=$1 AND event_type='lease.renew')`, a.OwnerID).Scan(&receipts, &events))
	if receipts != 1 || events != 1 {
		t.Fatalf("normal renewal receipts/events %d/%d", receipts, events)
	}
	f.read("renew rollback + normal success")
}
