//go:build pg

package postgres

import (
	"context"
	"encoding/json"
	"os"
	"os/exec"
	"testing"

	"github.com/ningzio/agent-todo/loom/internal/adapters/gitlocal"
	"github.com/ningzio/agent-todo/loom/internal/transport/operator"
	"github.com/ningzio/agent-todo/loom/model"
)

func TestApprovalTarget(t *testing.T) {
	f := scenario(t)
	a := f.req.Actor
	d := Decision{Target: TargetFor(f.req, 1, 1), Action: "cancel", Ref: "decision", Evidence: "signed record", Approver: a.OwnerID}
	h := Control{Store: f.first, Request: f.req, Resolve: func(context.Context, string) (Decision, error) { return d, nil }}
	cmd := operator.Command{Action: "cancel", Approval: d.Ref}
	h.Request.Actor.WorkflowID = fixtureID(t)
	if _, err := h.Execute(f.ctx, cmd); err == nil {
		t.Fatal("changed target")
	}
	h.Request = f.req
	_, e := h.Execute(f.ctx, cmd)
	mustPG(t, e)
	if _, e = h.Execute(f.ctx, cmd); e == nil || f.number("SELECT count(*) FROM supervisor_facts WHERE owner_id=$1 AND operation='operator'", a.OwnerID) != 1 {
		t.Fatal("approval replay")
	}
}

func TestResourceBoundaries(t *testing.T) {
	for _, scope := range []string{"project", "workflow"} {
		f := scenario(t)
		a := f.req.Actor
		f.exec("UPDATE budget_ledgers SET limit_units=2 WHERE owner_id=$1 AND scope_type=$2", a.OwnerID, scope)
		v, e := f.first.Claim(f.ctx, f.req)
		f.reject(scope, e, model.ErrorQuotaExceeded, v)
		if f.number("SELECT sum(reserved_units) FROM budget_ledgers WHERE owner_id=$1", a.OwnerID) != 0 {
			t.Fatal("partial reserve")
		}
	}
	f := scenario(t)
	s, c, a := f.first, f.ctx, f.req.Actor
	if s.RegisterDomain(c, fixtureID(t), string(a.OwnerID), "other") == nil {
		t.Fatal("shared pool")
	}
	f.req.ProviderRequests = []ProviderRequest{{"provider/A", 1}, {"provider/B", 2}}
	f.claim(true)
	mustPG(t, s.Interrupt(c, a, f.req.LeaseID, true))
	if s.ConfirmStop(c, f.alloc(), "unverified") == nil {
		t.Fatal("string evidence")
	}
	mustPG(t, s.ConfirmStop(c, f.alloc(), f.proof("stop", f.alloc())))
	mustPG(t, s.AccountRequest(c, a.OwnerID, f.req.AttemptID, "provider/A", 2, true, "bill-A"))
	if f.number("SELECT count(*) FROM budget_reservations WHERE owner_id=$1 AND unknown_units=2 AND confirmed_units=2 AND reserved_units=2 AND status='unknown'", a.OwnerID) != 4 || f.number("SELECT count(*) FROM supervisor_facts WHERE owner_id=$1 AND operation='stop'", a.OwnerID) != 1 {
		t.Fatal("B was released or missing stop audit")
	}
}

func TestAuditDenial(t *testing.T) {
	f := scenario(t)
	s, c, a := f.first, f.ctx, f.req.Actor
	id := fixtureID(t)
	mustPG(t, s.ConsumePermit(c, a, id, "send", "proof"))
	if s.ConsumePermit(c, a, id, "new-key", "new-proof") == nil {
		t.Fatal("permit replay")
	}
	f.claim(true)
	mustPG(t, os.Remove(s.journal.Directory+"/00000000000000000001.json"))
	if s.ConsumePermit(c, a, fixtureID(t), "send", "proof") == nil {
		t.Fatal("partial audit allowed permit")
	}
	if _, err := s.RevokeGrant(c, a.OwnerID, a.GrantID, a.OwnerID, a.RecoveryEpoch, 1); err == nil {
		t.Fatal("missing audit hidden")
	}
	if f.number("SELECT count(*) FROM grants WHERE owner_id=$1 AND status='revoked'", a.OwnerID) != 1 || f.number("SELECT count(*) FROM owner_freezes WHERE owner_id=$1", a.OwnerID) != 1 {
		t.Fatal("missing local denial")
	}
	if err := s.RevalidateEffect(c, a, f.req.LeaseID); err == nil {
		t.Fatal("admitted after denial")
	}
	mustPG(t, s.ExitWithoutResult(c, a, f.req.LeaseID, f.proof("exit", f.alloc())))
}

func TestMissingRestoreObjects(t *testing.T) {
	f := scenario(t)
	a, c, s := f.req.Actor, f.ctx, f.first
	w := RecoveryWindow{Owner: a.OwnerID, OldEpoch: a.RecoveryEpoch, NewEpoch: "new", Permit: fixtureID(t), RestoreLSN: "0/1", ThroughLSN: "0/2", AuditRef: "fixture"}
	mustPG(t, s.ConsumePermit(c, a, w.Permit, "send", "proof"))
	dir := t.TempDir()
	gitRun(t, dir, "init", "-q", "-b", "fixture")
	head := gitCommit(t, dir, "file", "data")
	f.code(dir, head)
	f.claim(true)
	ref := PrivateRef("child", a, a.TaskID, 1, f.req.AttemptID)
	writer := &faultRef{Ref: gitlocal.Ref{Repo: dir, Allowed: ref}}
	intent := GitIntent{fixtureID(t), a.TaskID, f.req.LeaseID, 1, 1, f.input(a.TaskID), ref, gitlocal.Absent, head, dir, 1}
	mustPG(t, s.ApplyRef(c, a, intent, writer))
	if _, e := s.SubmitResult(c, a, f.req.LeaseID, f.result, "omit-ref", []byte("{}")); e == nil {
		t.Fatal("omitted delivery")
	}
	alias, err := json.Marshal(map[string]string{"Head": head, "repository": dir, "base": head, "ref": ref})
	mustPG(t, err)
	if _, e := s.SubmitResult(c, a, f.req.LeaseID, f.result, "aliased-ref", alias); e == nil {
		t.Fatal("noncanonical code key bypassed stored head")
	}
	f.exec("DELETE FROM ref_issues WHERE owner_id=$1", a.OwnerID)
	f.exec("DELETE FROM effects WHERE owner_id=$1", a.OwnerID)
	f.exec("DELETE FROM attempts WHERE owner_id=$1", a.OwnerID)
	f.exec("DELETE FROM once_use_consumptions WHERE owner_id=$1", a.OwnerID)
	mustPG(t, s.FreezeOwner(c, a.OwnerID, w.OldEpoch, w.NewEpoch))
	sealFixture(t, s, &w)
	mustPG(t, s.RestoreDenials(c, w))
	if s.ApplyRef(c, a, intent, writer) == nil || writer.calls != 1 || f.number("SELECT count(*) FROM effects WHERE owner_id=$1", a.OwnerID) != 0 {
		t.Fatal("reissued absent effect")
	}
	if f.number("SELECT count(*) FROM once_use_consumptions WHERE owner_id=$1", a.OwnerID) != 1 {
		t.Fatal("lost permit")
	}
	spec := f.cred
	spec.CredentialID = fixtureID(t)
	spec.RecoveryEpoch = w.NewEpoch
	if _, _, e := s.SetCredentialCeiling(c, spec); e == nil {
		t.Fatal("new key bypassed freeze")
	}
	mustPG(t, os.Remove(s.journal.Directory+"/00000000000000000002.json"))
	if s.RestoreDenials(c, w) == nil {
		t.Fatal("partial coverage")
	}
}

func TestReviewCancel(t *testing.T) {
	f := scenario(t)
	f.claim(true)
	a := f.req.Actor
	_, err := f.second.RevokeGrant(f.ctx, a.OwnerID, a.GrantID, a.OwnerID, a.RecoveryEpoch, 1)
	mustPG(t, err)
	if f.first.Interrupt(f.ctx, a, f.req.LeaseID, true) == nil || f.number("SELECT count(*) FROM workflows WHERE owner_id=$1 AND status='running'", a.OwnerID) != 1 {
		t.Fatal("revoked actor cancelled workflow")
	}
}

func TestReviewBudgets(t *testing.T) {
	f := scenario(t)
	a := f.req.Actor
	if !validBudgetNeeds([]BudgetNeed{{"owner", a.OwnerID, "test", 3}, {"project", a.ProjectID, "test", 3}, {"task", a.TaskID, "test", 3}, {"workflow", a.WorkflowID, "test", 3}}, a) {
		t.Fatal("four scopes rejected")
	}
}

func TestReviewMissingAudit(t *testing.T) {
	f := scenario(t)
	s, e := NewA3A4Store(f.db, nil)
	if e != nil {
		return
	}
	if _, e = s.Claim(f.ctx, f.req); e == nil {
		t.Fatal("issued execution without ledger")
	}
}

func TestInterruptedAuthorization(t *testing.T) {
	for _, kind := range []string{"grant.revoked", "missing"} {
		t.Run(kind, func(t *testing.T) {
			f := scenario(t)
			f.claim(false)
			a, s, c := f.req.Actor, f.first, f.ctx
			if kind == "missing" {
				mustPG(t, os.Remove(s.journal.Directory+"/head"))
			} else {
				mustPG(t, s.register(c, a.OwnerID, a.RecoveryEpoch, kind, string(a.GrantID)+"/1", a.GrantID))
			}
			if _, e := s.StartAttempt(c, a, f.req.LeaseID, "after"); e == nil || f.number("SELECT count(*) FROM attempts WHERE owner_id=$1 AND status='running'", a.OwnerID) != 0 {
				t.Fatal("launched without authority")
			}
		})
	}
}

// Simulate a second process disappearing after the independent fsync, before
// any PG state changes. The contender has already passed its initial check.
func TestPendingDenialInFlight(t *testing.T) {
	if os.Getenv("LOOM_DENIAL_FIXTURE") == "1" {
		// Reopen independently. This child process has no DB connection.
		args := os.Args[len(os.Args)-5:]
		j := &AuditJournal{Directory: args[0]}
		_, _, err := j.scan(&AuditEntry{Owner: model.ID(args[1]), Epoch: args[2], Kind: args[3], SemanticID: args[4], Facts: json.RawMessage("{}")})
		mustPG(t, err)
		return
	}
	for _, op := range []string{"claim", "start", "receipt", "submit", "issue"} {
		t.Run(op, func(t *testing.T) {
			f := scenario(t)
			c, a, s := f.ctx, f.req.Actor, f.first
			point := "preflight"
			var intent GitIntent
			writer := &barrierWriter{read: func() {}, old: gitlocal.Absent}
			if op == "issue" {
				point = "issue_preflight"
				f.code("repo", "1111111111111111111111111111111111111111")
			}
			if op != "claim" {
				f.claim(op == "submit" || op == "issue")
			}
			if op == "issue" {
				intent = GitIntent{fixtureID(t), a.TaskID, f.req.LeaseID, 1, 1, f.input(a.TaskID), PrivateRef("child", a, a.TaskID, 1, f.req.AttemptID), writer.old, "2222222222222222222222222222222222222222", "repo", 1}
			}
			before := f.read("before")
			reached, resume := f.pause(point)
			done := asyncPG(func() (any, error) {
				switch op {
				case "claim":
					return s.Claim(c, f.req)
				case "start":
					return s.StartAttempt(c, a, f.req.LeaseID, "pending")
				case "receipt":
					return s.ReadReceipt(c, a, "claim", "dispatch/"+string(f.req.DispatchID), f.req.IdempotencyKey)
				case "submit":
					return f.business(s, "submit")
				default:
					return nil, s.ApplyRef(c, a, intent, writer)
				}
			})
			awaitPause(f, reached, done)
			peer, e := NewA3A4Store(f.second.db, &AuditJournal{Directory: s.journal.Directory})
			mustPG(t, e)
			kind, key := "grant.revoked", string(a.GrantID)+"/1"
			if op == "start" || op == "issue" {
				kind, key = "credential.revoked", string(a.CredentialID)+"/1"
			}
			if op == "receipt" {
				kind, key = "session.revoked", string(a.TaskID)+"/"+a.SessionKey+"/1"
			}
			if op == "claim" {
				cmd := exec.CommandContext(c, os.Args[0], "-test.run=^TestPendingDenialInFlight$", "--", s.journal.Directory, string(a.OwnerID), a.RecoveryEpoch, kind, key)
				cmd.Env = []string{"LOOM_DENIAL_FIXTURE=1"}
				if out, err := cmd.CombinedOutput(); err != nil {
					t.Fatalf("journal process: %v %s", err, out)
				}
				t.Log("journal-only process exited")
			} else {
				mustPG(t, peer.register(c, a.OwnerID, a.RecoveryEpoch, kind, key, a.AgentID))
			}
			f.reject("durable denial", s.journal.checkAuthority(a), model.ErrorAuthorizationChanged, nil)
			if f.read("journal only") != before || f.number("SELECT count(*) FROM owner_freezes WHERE owner_id=$1", a.OwnerID) != 0 {
				t.Fatal("PG changed before release")
			}
			resume()
			result := <-done
			t.Logf("after denial error=%v CAS=%d", result.err, writer.called)
			after := f.read("after")
			if writer.called != 0 || after != before || f.number("SELECT count(*) FROM ref_issues WHERE owner_id=$1 AND issued_at IS NOT NULL", a.OwnerID) != 0 ||
				f.number("SELECT count(*) FROM attempts WHERE owner_id=$1 AND status='running'", a.OwnerID) != map[string]int{"issue": 1, "submit": 1}[op] {
				t.Errorf("unexpected side effect after %s", kind)
			}
			if op == "issue" {
				entries, _, err := s.journal.scan(nil)
				mustPG(t, err)
				for _, entry := range entries {
					if entry.Kind == "issue" {
						t.Fatal("issued after pending denial")
					}
				}
			}
			f.reject(op, result.err, model.ErrorAuthorizationChanged, result.value)
		})
	}
}

type admittedWriter struct {
	*barrierWriter
	f *pgCase
}

func (w admittedWriter) CAS(ctx context.Context, ref, old, next string) error {
	w.f.assertAdmissionHeld()
	if w.f.number("SELECT count(*) FROM ref_issues WHERE owner_id=$1 AND issued_at IS NOT NULL", w.f.req.Actor.OwnerID) != 1 {
		w.f.t.Fatal("issue not committed before CAS")
	}
	return w.barrierWriter.CAS(ctx, ref, old, next)
}

func TestAdmissionThroughCAS(t *testing.T) {
	f := scenario(t)
	c, a, s := f.ctx, f.req.Actor, f.first
	f.code("repo", "1111111111111111111111111111111111111111")
	f.claim(true)
	w := admittedWriter{&barrierWriter{read: func() {}, old: gitlocal.Absent}, f}
	x := GitIntent{fixtureID(t), a.TaskID, f.req.LeaseID, 1, 1, f.input(a.TaskID), PrivateRef("child", a, a.TaskID, 1, f.req.AttemptID), w.old, "2222222222222222222222222222222222222222", "repo", 1}
	mustPG(t, s.ApplyRef(c, a, x, w))
	if w.called != 1 {
		t.Fatal(w.called)
	}
	_, err := f.revoke("grant")
	mustPG(t, err)
	if s.ApplyRef(c, a, x, w) == nil || w.called != 1 {
		t.Fatal("old writer reused")
	}
}
