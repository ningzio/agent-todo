//go:build pg

package postgres

import (
	"context"
	"encoding/json"
	"net"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/ningzio/agent-todo/loom/internal/transport/operator"
)

func TestCLI(t *testing.T) {
	f := scenario(t)
	dir := t.TempDir()
	bin := filepath.Join(dir, "loom-cli")
	b, e := exec.Command("go", "build", "-o", bin, "../../../cmd/loom-cli").CombinedOutput()
	if e != nil {
		t.Fatal(e, string(b))
	}
	path := filepath.Join(dir, "op")
	l, e := net.Listen("unix", path)
	mustPG(t, e)
	defer func() { _ = l.Close() }()
	h := Control{Store: f.first, Request: f.req, Resolve: func(_ context.Context, ref string) (Decision, error) {
		gen := int64(1)
		if ref == "approved-cancel" || ref == "approved-revoke" {
			gen = 2
		}
		return Decision{Target: TargetFor(f.req, gen, 1), Provider: string(f.req.AttemptID), Ref: ref, Approver: f.req.Actor.OwnerID, Evidence: "fixture", Action: strings.TrimPrefix(ref, "approved-"), Version: 1, Result: f.result, Reason: "revise", Criteria: "new check", Usage: 2}, nil
	}}
	call := func(action, approval, want string, success bool) {
		t.Helper()
		done := make(chan error, 1)
		go func() {
			conn, err := l.Accept()
			if err == nil {
				err = operator.ServeOne(f.ctx, conn, h.Execute)
			}
			done <- err
		}()
		out, err := exec.CommandContext(f.ctx, bin, "-socket", path, "-approval", approval, action).CombinedOutput()
		select {
		case e := <-done:
			mustPG(t, e)
		case <-f.ctx.Done():
			t.Fatal(f.ctx.Err())
		}
		t.Log(action, strings.TrimSpace(string(out)), err)
		if (err == nil) != success || strings.TrimSpace(string(out)) != want {
			t.Fatal(action, err, string(out))
		}
	}
	f.exec("UPDATE tasks SET status='waiting' WHERE owner_id=$1", f.req.Actor.OwnerID)
	call("status", "", "waiting", true)
	call("unblock", "", "blocked", false)
	call("unblock", "approved-rework", "blocked", false)
	call("unblock", "approved-unblock", "unblock committed", true)
	call("unblock", "approved-unblock", "blocked", false)
	call("candidates", "", "push_assigned", true)
	f.claim(true)
	_, e = f.first.SubmitResult(f.ctx, f.req.Actor, f.req.LeaseID, f.result, "done", json.RawMessage("{}"))
	mustPG(t, e)
	call("reconcile", "approved-reconcile", "reconcile committed", true)
	var workflowStatus string
	mustPG(t, f.db.QueryRowContext(f.ctx, `SELECT status FROM workflows WHERE owner_id=$1 AND workflow_id=$2`, f.req.Actor.OwnerID, f.req.Actor.WorkflowID).Scan(&workflowStatus))
	if workflowStatus != "succeeded" {
		t.Fatalf("task reconciliation changed terminal Workflow status to %q", workflowStatus)
	}
	call("rework", "approved-rework", "rework committed", true)
	call("cancel", "approved-cancel", "cancel committed", true)
	call("revoke", "approved-revoke", "revoke committed", true)
}
