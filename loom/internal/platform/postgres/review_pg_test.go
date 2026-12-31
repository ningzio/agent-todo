//go:build pg

package postgres

import (
	"context"
	"os"
	"testing"

	"github.com/ningzio/agent-todo/loom/model"

	"github.com/ningzio/agent-todo/loom/internal/adapters/gitlocal"
)

type barrierWriter struct {
	called int
	read   func()
	old    string
}

func (w *barrierWriter) Repository() string                           { return "repo" }
func (w *barrierWriter) Read(context.Context, string) (string, error) { w.read(); return w.old, nil }

func (w *barrierWriter) CAS(context.Context, string, string, string) error { w.called++; return nil }

func TestReviewIssue(t *testing.T) {
	f := scenario(t)
	dir := t.TempDir()
	gitRun(t, dir, "init", "-q", "-b", "fixture")
	head := gitCommit(t, dir, "file", "data")
	f.code(dir, head)
	f.claim(true)
	a, c := f.req.Actor, f.ctx
	ref := PrivateRef("child", a, a.TaskID, 1, f.req.AttemptID)
	w := &faultRef{Ref: gitlocal.Ref{Repo: dir, Allowed: ref}, afterRead: func() {
		_, e := f.second.RevokeGrant(c, a.OwnerID, a.GrantID, a.OwnerID, a.RecoveryEpoch, 1)
		mustPG(t, e)
	}}
	x := GitIntent{fixtureID(t), a.TaskID, f.req.LeaseID, 1, 1, f.input(a.TaskID), ref, gitlocal.Absent, head, dir, 1}
	if f.first.ApplyRef(c, a, x, w) == nil || w.calls != 0 || f.number("SELECT count(*) FROM grants WHERE owner_id=$1 AND status='revoked'", a.OwnerID) != 1 {
		t.Fatalf("CASCalls=%d after revoke", w.calls)
	}
}

func TestReviewBinding(t *testing.T) {
	f := scenario(t)
	a := f.req.Actor
	f.exec("INSERT INTO input_bindings(owner_id,task_id,generation,edge_id,binding_status,result_id,result_version,result_digest) VALUES($1,$2,1,$3,'invalidated',$4,1,'old')", a.OwnerID, a.TaskID, fixtureID(t), fixtureID(t))
	if _, e := f.first.Claim(f.ctx, f.req); e == nil {
		t.Fatal("claimed invalidated dependency")
	}
}

func TestReviewPlan(t *testing.T) {
	f := scenario(t)
	f.claim(true)
	base := "1111111111111111111111111111111111111111"
	m := gitlocal.Manifest{Round: fixtureID(t), Generation: 1, Base: base, Items: []gitlocal.Change{{Task: fixtureID(t), Result: fixtureID(t), Version: 1, Base: base, Head: base, Input: "invented"}}}
	if _, e := f.first.PlanIntegration(f.ctx, f.req, m); e == nil {
		t.Fatal("invented child accepted")
	}
}

func TestAuditWriteBarrier(t *testing.T) {
	f := scenario(t)
	a, c, s := f.req.Actor, f.ctx, f.first
	f.code("repo", "1111111111111111111111111111111111111111")
	f.claim(true)
	read := false
	w := &barrierWriter{old: gitlocal.Absent, read: func() { read = true; mustPG(t, os.Remove(s.journal.Directory+"/head")) }}
	x := GitIntent{fixtureID(t), a.TaskID, f.req.LeaseID, 1, 1, f.input(a.TaskID), PrivateRef("child", a, a.TaskID, 1, f.req.AttemptID), w.old, "2222222222222222222222222222222222222222", "repo", 1}
	for _, mutate := range []func(*GitIntent){func(y *GitIntent) { y.Repository = "wrong" }, func(y *GitIntent) { y.Ref += "/other" }, func(y *GitIntent) { y.GraphRevision++ }, func(y *GitIntent) { y.Manifest = "other" }} {
		y := x
		mutate(&y)
		if s.ApplyRef(c, a, y, w) == nil || read || w.called != 0 {
			t.Fatal("wrong scope reached adapter")
		}
	}
	e := s.ApplyRef(c, a, x, w)
	code, _ := ErrorCode(e)
	if code != model.ErrorBlocked || !read || w.called != 0 || f.number("SELECT count(*) FROM ref_issues WHERE owner_id=$1 AND issued_at IS NOT NULL", a.OwnerID) != 0 {
		t.Fatal("missing journal allowed issue", e, w.called)
	}
}
