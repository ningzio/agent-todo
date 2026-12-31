//go:build pg

package postgres

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"os/exec"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/ningzio/agent-todo/loom/internal/transport/sse"
)

func TestAdmission(t *testing.T) {
	t.Run("pullAndExpiry", func(t *testing.T) {
		f := scenario(t)
		r := f.req
		s, c := f.first, f.ctx
		got, e := s.ClaimNext(c, r)
		mustPG(t, e)
		if got.LeaseID != "" {
			t.Fatal("pull took push")
		}
		f.exec("UPDATE assignments SET dispatch_expires_at=now() WHERE owner_id=$1", r.Actor.OwnerID)
		mustPG(t, s.ExpireOffer(c, r.Actor, r.DispatchID))
		r.DispatchID = fixtureID(t)
		got, e = s.ClaimNext(c, r)
		mustPG(t, e)
		if got.LeaseID != r.LeaseID {
			t.Fatal(got)
		}
		again, e := s.ClaimNext(c, r)
		mustPG(t, e)
		if !again.Replayed {
			t.Fatal(again)
		}
	})
	t.Run("twoProjects", func(t *testing.T) {
		f := scenario(t)
		s, c, a := f.first, f.ctx, f.req.Actor
		b := f.other(false)
		b.Actor.ProjectID = fixtureID(t)
		b.Actor.GrantID = fixtureID(t)
		grant := f.grant
		grant.ProjectID = b.Actor.ProjectID
		grant.GrantID = b.Actor.GrantID
		_, e := s.CreateGrant(c, grant)
		mustPG(t, e)
		f.exec("UPDATE workflows SET project_id=$3 WHERE owner_id=$1 AND workflow_id=$2", a.OwnerID, b.Actor.WorkflowID, b.Actor.ProjectID)
		f.exec("UPDATE task_defs SET budget=jsonb_set(budget,'{1,scope_id}',to_jsonb($3::text)) WHERE owner_id=$1 AND task_id=$2", a.OwnerID, b.Actor.TaskID, b.Actor.ProjectID)
		f.exec("INSERT INTO budget_ledgers(owner_id,scope_type,scope_id,period_key,limit_units) VALUES($1,'project',$2,'test',30)", a.OwnerID, b.Actor.ProjectID)
		f.exec("UPDATE tasks SET current_dispatch_id=NULL,current_dispatch_generation=NULL WHERE owner_id=$1", a.OwnerID)
		for _, r := range []*ClaimRequest{&f.req, &b} {
			_, e = s.Bind(c, subscriber(r.Actor), "subscribe", Subscription{Target: "fixture"}, time.Minute)
			mustPG(t, e)
			inv, e := s.Offer(c, f.scheduler(r.Actor), r.Actor, time.Minute)
			mustPG(t, e)
			r.DispatchID = inv.Dispatch
		}
		av, sub, _, e := s.Dequeue(c, subscriber(a))
		mustPG(t, e)
		if _, e = s.Assignments(c, subscriber(b.Actor), av.Dispatch); e == nil {
			t.Fatal("cross-project context")
		}
		wrong := b
		wrong.DispatchID = av.Dispatch
		if _, e = s.Claim(c, wrong); e == nil {
			t.Fatal("cross-project claim")
		}
		sub, e = s.Bind(c, subscriber(a), "unsubscribe", sub, 0)
		mustPG(t, e)
		sub, e = s.Bind(c, subscriber(a), "subscribe", sub, time.Minute)
		mustPG(t, e)
		f.exec("UPDATE subscriptions SET expires_at=now() WHERE owner_id=$1 AND subscription_id=$2", a.OwnerID, sub.ID)
		expired, e := s.Bind(c, subscriber(a), "", Subscription{}, 0)
		mustPG(t, e)
		if expired.Status != "expired" {
			t.Fatal("TTL", expired)
		}
		f.claim(true)
		again, e := s.Claim(c, f.req)
		mustPG(t, e)
		if !again.Replayed || again.TaskID != a.TaskID {
			t.Fatal(again)
		}
		if f.number("SELECT count(*) FROM attempts WHERE owner_id=$1 AND task_id=$2", a.OwnerID, b.Actor.TaskID) != 0 {
			t.Fatal("B claimed")
		}
		bv, _, _, e := s.Dequeue(c, subscriber(b.Actor))
		mustPG(t, e)
		if bv.Dispatch != b.DispatchID {
			t.Fatal("independence")
		}
		f.finishStarted()
		_, e = s.Claim(c, b)
		mustPG(t, e)
		if _, e = s.Claim(c, f.req); e == nil {
			t.Fatal("late A")
		}
	})
	t.Run("restartExitZero", func(t *testing.T) {
		f := scenario(t)
		f.claim(true)
		a, c, s := f.req.Actor, f.ctx, f.first
		mustPG(t, exec.CommandContext(c, "true").Run())
		if s.ConfirmRestart(c, a, "") == nil || s.ConfirmRestart(c, a, "before-stop") == nil {
			t.Fatal("unverified restart")
		}
		mustPG(t, s.ExitWithoutResult(c, a, f.req.LeaseID, f.proof("exit", f.alloc())))
		mustPG(t, s.ConfirmRestart(c, a, f.proof("restart", f.alloc())))
		if s.ConfirmStop(c, f.alloc(), "old") == nil {
			t.Fatal("old stop")
		}
		if _, e := s.StartAttempt(c, a, f.req.LeaseID, "late"); e == nil {
			t.Fatal("old generation")
		}
		if f.number("SELECT count(*) FROM results WHERE owner_id=$1", a.OwnerID) != 0 || f.number("SELECT count(*) FROM agent_instances WHERE owner_id=$1 AND generation=2 AND status='registered'", a.OwnerID) != 1 {
			t.Fatal("exit advanced")
		}
	})
	t.Run("sseReconnect", func(t *testing.T) {
		f := scenario(t)
		f.claim(true)
		server := httptest.NewServer(sse.Handler(func(ctx context.Context, p Position) (Page, error) { return f.first.Snapshot(ctx, f.req.Actor, p, 1) }))
		defer server.Close()
		read := func(previous string) string {
			req, e := http.NewRequestWithContext(f.ctx, "GET", server.URL, nil)
			mustPG(t, e)
			if previous != "" {
				req.Header.Set("Last-Event-ID", previous)
			}
			resp, e := server.Client().Do(req)
			if e != nil {
				t.Fatal(e)
			}
			defer func() { _ = resp.Body.Close() }()
			b, e := io.ReadAll(resp.Body)
			mustPG(t, e)
			if resp.StatusCode != 200 {
				t.Fatal(string(b))
			}
			return string(b)
		}
		first := read("")
		id, _, _ := strings.Cut(strings.TrimPrefix(first, "id: "), "\n")
		second := read(id)
		if !strings.Contains(first, "dispatch.claimed") || !strings.Contains(second, "lease.start") || read(id) != second {
			t.Fatal(first, second)
		}
	})
}

func (f *pgCase) finishStarted() {
	_, e := f.first.SubmitResult(f.ctx, f.req.Actor, f.req.LeaseID, f.result, "finish", []byte("{}"))
	mustPG(f.t, e)
	mustPG(f.t, f.first.ConfirmStop(f.ctx, f.alloc(), f.proof("stop", f.alloc())))
}

func TestOwnerStreamPressure(t *testing.T) {
	f := scenario(t)
	reqs := []ClaimRequest{f.req}
	for range 19 {
		reqs = append(reqs, f.other(true))
	}
	owner := f.req.Actor.OwnerID
	f.exec("UPDATE budget_ledgers SET limit_units=100 WHERE owner_id=$1", owner)
	f.exec("UPDATE agent_cards SET slot_capacity=20 WHERE owner_id=$1", owner)
	start := make(chan struct{})
	results := make(chan outcome[time.Duration], 20)
	for _, r := range reqs {
		s, e := NewA3A4Store(fixturePool(t), f.first.journal)
		mustPG(t, e)
		mustPG(t, s.db.PingContext(f.ctx))
		go func() {
			<-start
			at := time.Now()
			_, err := s.Claim(f.ctx, r)
			results <- outcome[time.Duration]{time.Since(at), err}
		}()
	}
	close(start)
	var times []time.Duration
	for range reqs {
		r := <-results
		mustPG(t, r.err)
		times = append(times, r.value)
	}
	slices.Sort(times)
	if f.number("SELECT count(*) FROM physical_slots WHERE owner_id=$1 AND status='occupied'", owner) != 20 || f.number("SELECT max(sequence)-min(sequence)+1-count(*) FROM events WHERE owner_id=$1", owner) != 0 {
		t.Fatal("non-contiguous stream")
	}
	t.Log("20 concurrent claims, owner stream, warm connections, p95", times[18], "max", times[19])
}
