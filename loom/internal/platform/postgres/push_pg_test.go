//go:build pg

package postgres

import (
	"crypto/ed25519"
	"database/sql"
	"encoding/json"
	"errors"
	"os"
	"testing"
	"time"

	"github.com/ningzio/agent-todo/loom/internal/adapters/envelope"
	"github.com/ningzio/agent-todo/loom/model"
)

func scenario(t *testing.T) *pgCase {
	t.Helper()
	if os.Getenv("LOOM_PG_FIXTURE") != "1" {
		t.Skip("isolated fixture required")
	}
	db := fixturePool(t)
	mustPG(t, ApplyMigrations(t.Context(), db))
	return newPGCase(t, db, true)
}

func TestPush(t *testing.T) {
	for _, mode := range []string{"signed", "unsubscribe", "ttl", "expiredDispatch", "oauth", "wrongTarget", "cancelled", "generation", "renew"} {
		t.Run(mode, func(t *testing.T) {
			f := scenario(t)
			c, s, a := f.ctx, f.first, f.req.Actor
			f.exec("UPDATE tasks SET current_dispatch_id=NULL,current_dispatch_generation=NULL WHERE owner_id=$1", a.OwnerID)
			sub, err := s.Bind(c, subscriber(a), "subscribe", Subscription{Target: "fixture"}, time.Minute)
			mustPG(t, err)
			sub, err = s.Bind(c, subscriber(a), "renew", sub, time.Minute)
			mustPG(t, err)
			got, err := s.Bind(c, subscriber(a), "", Subscription{}, 0)
			mustPG(t, err)
			if got != sub || sub.Revision != 2 {
				t.Fatal(got)
			}
			v, err := s.Offer(c, f.scheduler(a), a, time.Minute)
			mustPG(t, err)
			f.req.DispatchID = v.Dispatch
			ok, err := s.PullCandidate(c, a)
			mustPG(t, err)
			if ok {
				t.Fatal("push eligible for pull")
			}
			switch mode {
			case "renew":
				sub, err = s.Bind(c, subscriber(a), "renew", sub, time.Minute)
				mustPG(t, err)
			case "unsubscribe":
				_, err = s.Bind(c, subscriber(a), "unsubscribe", sub, 0)
				mustPG(t, err)
			case "ttl":
				f.exec("UPDATE subscriptions SET expires_at=now() WHERE owner_id=$1", a.OwnerID)
			case "expiredDispatch":
				f.exec("UPDATE assignments SET dispatch_expires_at=now() WHERE owner_id=$1", a.OwnerID)
			case "generation":
				f.exec("UPDATE tasks SET generation=2 WHERE owner_id=$1", a.OwnerID)
			case "cancelled":
				f.exec("UPDATE workflows SET status='cancelled' WHERE owner_id=$1", a.OwnerID)
			case "wrongTarget":
				for _, field := range []string{"Project", "Agent", "Task", "Owner"} {
					r := f.req
					switch field {
					case "Project":
						r.Actor.ProjectID = fixtureID(t)
					case "Agent":
						r.Actor.AgentID = fixtureID(t)
					case "Task":
						r.Actor.TaskID = fixtureID(t)
					case "Owner":
						r.Actor.OwnerID = fixtureID(t)
					}
					if _, err = s.Claim(c, r); err == nil {
						t.Fatal(field)
					}
				}
				return
			case "oauth":
				f.exec("UPDATE credential_ceilings SET issuer_ref='oauth' WHERE owner_id=$1", a.OwnerID)
				for _, stamp := range []time.Time{{}, time.Now().Add(-31 * time.Second), time.Now().Add(time.Minute)} {
					f.req.Actor.OnlineVerifiedAt = stamp
					result, e := s.Claim(c, f.req)
					f.reject("closed", e, model.ErrorAuthorizationChanged, result)
				}
				f.req.Actor.OnlineVerifiedAt = time.Now()
				f.claim(true)
				return
			}
			sent, b, event, e := s.Dequeue(c, subscriber(a))
			if mode != "signed" && mode != "renew" {
				if e == nil || sent.Dispatch != "" {
					t.Fatal("unexpected delivery")
				}
				if mode == "expiredDispatch" || mode == "generation" || mode == "cancelled" {
					if _, err = s.Claim(c, f.req); err == nil {
						t.Fatal("invalid offer")
					}
					return
				}
				if !errors.Is(e, sql.ErrNoRows) {
					t.Fatal(e)
				}
				for _, id := range []model.ID{"", v.Dispatch} {
					list, e := s.Assignments(c, subscriber(a), id)
					mustPG(t, e)
					if len(list) != 1 || list[0] != v {
						t.Fatal(list)
					}
				}
				f.claim(false)
				return
			}
			mustPG(t, e)
			if sent != v || b != sub {
				t.Fatal(sent, b)
			}
			now := time.Now().UTC()
			raw, e := json.Marshal(envelope.Message{Owner: v.Owner, Project: v.Project, Task: v.Task, Dispatch: v.Dispatch, Subscription: b.ID, Event: event, Generation: 1, Revision: model.Generation(b.Revision), Epoch: v.Epoch, Sent: now})
			mustPG(t, e)
			pub, priv, e := ed25519.GenerateKey(nil)
			mustPG(t, e)
			sig := ed25519.Sign(priv, raw)
			for _, i := range []int{0, 1, 2} {
				who, at, data := a.OwnerID, now, raw
				switch i {
				case 0:
					who = fixtureID(t)
				case 1:
					at = now.Add(time.Minute)
				case 2:
					data = append(data, ' ')
				}
				if _, err = envelope.Verify(pub, data, sig, who, at, time.Minute); err == nil {
					t.Fatal(i)
				}
			}
			for i := range 2 {
				m, e := envelope.Verify(pub, raw, sig, a.OwnerID, now, time.Minute)
				mustPG(t, e)
				f.req.DispatchID = m.Dispatch
				f.req.IdempotencyKey = string(m.Event)
				lease, e := s.Claim(c, f.req)
				mustPG(t, e)
				started, e := s.StartAttempt(c, a, lease.LeaseID, "start")
				mustPG(t, e)
				if lease.Replayed != (i == 1) || started.Replayed != lease.Replayed {
					t.Fatal(lease, started)
				}
			}
			mustPG(t, s.Acknowledge(c, subscriber(a), event, b.ID))
			_, err = s.ReportProgress(c, a, f.req.LeaseID, "progress", 1)
			mustPG(t, err)
			_, err = s.SubmitResult(c, a, f.req.LeaseID, f.result, "done", json.RawMessage(`{"ok":true}`))
			mustPG(t, err)
			f.read("signed synthetic")
		})
	}
}

func TestRenewalRecoveryReadsCurrentBindingWithoutStaleWrites(t *testing.T) {
	f := scenario(t)
	p := subscriber(f.req.Actor)
	initial, err := f.first.Bind(f.ctx, p, "subscribe", Subscription{Target: p.Destination}, time.Minute)
	mustPG(t, err)
	committed, err := f.first.Bind(f.ctx, p, "renew", initial, time.Minute)
	mustPG(t, err)
	if committed.ID != initial.ID || committed.Revision != initial.Revision+1 {
		t.Fatalf("committed renewal = %+v, initial=%+v", committed, initial)
	}
	for _, op := range []string{"renew", "subscribe", "unsubscribe"} {
		got, err := f.second.Bind(f.ctx, p, op, initial, time.Minute)
		f.reject("stale "+op, err, model.ErrorConflict, got)
	}
	for range 2 {
		got, err := f.second.Bind(f.ctx, p, "", Subscription{}, 0)
		mustPG(t, err)
		if got != committed {
			t.Fatalf("read changed current binding: got %+v, want %+v", got, committed)
		}
	}
	current, err := f.first.Bind(f.ctx, p, "renew", committed, time.Minute)
	mustPG(t, err)
	if current.ID != committed.ID || current.Revision != committed.Revision+1 {
		t.Fatalf("current renewal = %+v, previous=%+v", current, committed)
	}
}

func TestSubscriptionRenewalUpgradesLegacyProjectFilter(t *testing.T) {
	t.Run("adds missing project", func(t *testing.T) {
		f := scenario(t)
		p := subscriber(f.req.Actor)
		initial, err := f.first.Bind(f.ctx, p, "subscribe", Subscription{Target: p.Destination}, time.Minute)
		mustPG(t, err)
		f.exec(`UPDATE subscriptions SET filters=jsonb_set(filters,'{authorization_binding}',(filters->'authorization_binding')-'project_id',true) WHERE owner_id=$1 AND subscription_id=$2`, p.OwnerID, initial.ID)
		var before string
		mustPG(t, f.db.QueryRowContext(f.ctx, `SELECT COALESCE(filters->'authorization_binding'->>'project_id','') FROM subscriptions WHERE owner_id=$1 AND subscription_id=$2`, p.OwnerID, initial.ID).Scan(&before))
		if before != "" {
			t.Fatalf("legacy project filter = %q, want empty", before)
		}
		renewed, err := f.first.Bind(f.ctx, p, "renew", initial, time.Minute)
		mustPG(t, err)
		var storedProject string
		mustPG(t, f.db.QueryRowContext(f.ctx, `SELECT filters->'authorization_binding'->>'project_id' FROM subscriptions WHERE owner_id=$1 AND subscription_id=$2`, p.OwnerID, initial.ID).Scan(&storedProject))
		if storedProject != string(p.ProjectID) || renewed.Revision != initial.Revision+1 {
			t.Fatalf("renewed legacy filter project=%q revision=%d, want project=%s revision=%d", storedProject, renewed.Revision, p.ProjectID, initial.Revision+1)
		}
	})

	t.Run("does not replace another project", func(t *testing.T) {
		f := scenario(t)
		p := subscriber(f.req.Actor)
		initial, err := f.first.Bind(f.ctx, p, "subscribe", Subscription{Target: p.Destination}, time.Minute)
		mustPG(t, err)
		otherProject := fixtureID(t)
		f.exec(`UPDATE subscriptions SET filters=jsonb_set(filters,'{authorization_binding,project_id}',to_jsonb($3::text),true) WHERE owner_id=$1 AND subscription_id=$2`, p.OwnerID, initial.ID, string(otherProject))
		if _, err := f.first.Bind(f.ctx, p, "renew", initial, time.Minute); err == nil {
			t.Fatal("renew accepted a filter bound to another project")
		}
		var storedProject string
		var revision int64
		mustPG(t, f.db.QueryRowContext(f.ctx, `SELECT filters->'authorization_binding'->>'project_id',revision FROM subscriptions WHERE owner_id=$1 AND subscription_id=$2`, p.OwnerID, initial.ID).Scan(&storedProject, &revision))
		if storedProject != string(otherProject) || revision != initial.Revision {
			t.Fatalf("rejected renewal changed legacy binding project=%q revision=%d", storedProject, revision)
		}
	})
}

func TestLegacySubscriptionRecoveryRejectsMismatchedBinding(t *testing.T) {
	for _, test := range []struct{ name, change string }{
		{"agent", "agent_id=gen_random_uuid()"},
		{"target", "target_ref='elsewhere'"},
		{"audience", "filters=jsonb_set(filters,'{audience}',to_jsonb('another'::text))"},
		{"credential", "filters=jsonb_set(filters,'{authorization_binding,credential_id}',to_jsonb(gen_random_uuid()))"},
		{"credential version", "filters=jsonb_set(filters,'{authorization_binding,credential_version}','2')"},
		{"grant", "filters=jsonb_set(filters,'{authorization_binding,grant_id}',to_jsonb(gen_random_uuid()))"},
		{"grant version", "filters=jsonb_set(filters,'{authorization_binding,grant_version}','2')"},
		{"explicit null project", "filters=jsonb_set(filters,'{authorization_binding,project_id}','null')"},
	} {
		t.Run(test.name, func(t *testing.T) {
			f := scenario(t)
			p := subscriber(f.req.Actor)
			initial, err := f.first.Bind(f.ctx, p, "subscribe", Subscription{Target: p.Destination}, time.Minute)
			mustPG(t, err)
			f.exec(`UPDATE subscriptions SET filters=filters #- '{authorization_binding,project_id}' WHERE owner_id=$1`, p.OwnerID)
			f.exec("UPDATE subscriptions SET "+test.change+" WHERE owner_id=$1", p.OwnerID)
			for _, op := range []string{"", "renew", "subscribe"} {
				got, err := f.first.Bind(f.ctx, p, op, initial, time.Minute)
				f.reject("mismatched binding "+op, err, model.ErrorPermissionDenied, got)
			}
			if f.number(`SELECT count(*) FROM subscriptions WHERE owner_id=$1 AND subscription_id=$2 AND revision=$3
 AND filters#>>'{authorization_binding,project_id}' IS NULL`, p.OwnerID, initial.ID, initial.Revision) != 1 {
				t.Fatal("rejected recovery modified the stored binding")
			}
		})
	}
}

func subscriber(a A3A4Actor) ProjectSubscriptionActor {
	return ProjectSubscriptionActor{a.OwnerID, a.ProjectID, a.AgentID, a.CredentialID, a.GrantID, a.CredentialVersion, a.GrantVersion, a.RecoveryEpoch, "fixture", "dispatch.offered", a.OnlineVerifiedAt, a.OuterScopes}
}

func (f *pgCase) scheduler(a A3A4Actor) SchedulerActor {
	p := subscriber(a)
	p.AgentID = fixtureID(f.t)
	p.CredentialID = fixtureID(f.t)
	p.GrantID = fixtureID(f.t)
	p.OuterScopes = []string{"assignment.offer"}
	cred := f.cred
	cred.SubjectKey = subjectKey(p.AgentID)
	cred.CredentialID = p.CredentialID
	cred.Scopes = p.OuterScopes
	_, _, e := f.first.SetCredentialCeiling(f.ctx, cred)
	mustPG(f.t, e)
	g := f.grant
	g.ProjectID = a.ProjectID
	g.AgentID = p.AgentID
	g.GrantID = p.GrantID
	g.Actions = p.OuterScopes
	_, e = f.first.CreateGrant(f.ctx, g)
	mustPG(f.t, e)
	return SchedulerActor{ProjectSubscriptionActor: p}
}

func TestReviewProject(t *testing.T) {
	f := scenario(t)
	a := f.req.Actor
	s := f.first
	c := f.ctx
	_, e := s.Bind(c, subscriber(a), "subscribe", Subscription{Target: "fixture"}, time.Minute)
	mustPG(t, e)
	var reqs []ClaimRequest
	for range 2 {
		r := f.other(false)
		session := f.session
		session.TaskID = r.Actor.TaskID
		session.SessionKey = "future/" + string(session.TaskID)
		r.Actor.SessionKey = session.SessionKey
		_, _, e := s.SetTaskSessionPermissions(c, session)
		mustPG(t, e)
		f.exec("UPDATE tasks SET current_dispatch_id=NULL,current_dispatch_generation=NULL WHERE owner_id=$1 AND task_id=$2", a.OwnerID, r.Actor.TaskID)
		if _, err := s.Offer(c, SchedulerActor{ProjectSubscriptionActor: subscriber(a)}, r.Actor, time.Minute); err == nil {
			t.Fatal("self offer")
		}
		scheduler := f.scheduler(r.Actor)
		narrow := scheduler
		narrow.OuterScopes = []string{"task.claim"}
		if _, err := s.Offer(c, narrow, r.Actor, time.Minute); err == nil {
			t.Fatal("narrow offer")
		}
		v, e := s.Offer(c, scheduler, r.Actor, time.Minute)
		r.DispatchID = v.Dispatch
		reqs = append(reqs, r)
		mustPG(t, e)
	}
	if f.number("SELECT count(*) FROM wake_outbox WHERE owner_id=$1 AND delivery_metadata ? 'dispatch_id'", a.OwnerID) != 2 {
		t.Fatal("future tasks missed")
	}
	list, e := s.Assignments(c, subscriber(a), "")
	mustPG(t, e)
	if len(list) != 2 {
		t.Fatal(list)
	}
	for range 2 {
		v, _, _, err := s.Dequeue(c, subscriber(a))
		mustPG(t, err)
		if v.Dispatch != list[0].Dispatch {
			t.Fatal(v)
		}
		list = list[1:]
	}
	wrong := reqs[0]
	wrong.DispatchID = reqs[1].DispatchID
	if _, e = s.Claim(c, wrong); e == nil {
		t.Fatal("claimed substitute")
	}
}

func TestOfferWorkflowCeiling(t *testing.T) {
	f := scenario(t)
	a, s, c := f.req.Actor, f.first, f.ctx
	scheduler := f.scheduler(a)
	grant := f.grant
	grant.GrantID = fixtureID(t)
	grant.AgentID = scheduler.AgentID
	grant.WorkflowID = a.WorkflowID
	grant.Actions = []string{"assignment.read"}
	_, e := s.CreateGrant(c, grant)
	mustPG(t, e)
	f.exec("UPDATE tasks SET current_dispatch_id=NULL,current_dispatch_generation=NULL WHERE owner_id=$1", a.OwnerID)
	if _, e = s.Offer(c, scheduler, a, time.Minute); e == nil {
		t.Fatal("scheduler ignored workflow ceiling")
	}
	scheduler.WorkflowGrantID = grant.GrantID
	scheduler.WorkflowGrantVersion = 1
	_, e = s.Offer(c, scheduler, a, time.Minute)
	f.reject("workflow scope", e, model.ErrorPermissionDenied, nil)
}

func TestRenewOutbox(t *testing.T) {
	for _, mode := range []string{"pending", "retry", "ackRace", "rebind"} {
		t.Run(mode, func(t *testing.T) {
			f := scenario(t)
			a, s, c := f.req.Actor, f.first, f.ctx
			p := subscriber(a)
			bind := func(op string, sub Subscription) Subscription {
				b, e := s.Bind(c, p, op, sub, time.Minute)
				mustPG(t, e)
				return b
			}
			b := bind("subscribe", Subscription{Target: p.Destination})
			other := p
			other.ProjectID, other.GrantID = fixtureID(t), fixtureID(t)
			g := f.grant
			g.ProjectID, g.GrantID = other.ProjectID, other.GrantID
			_, err := s.CreateGrant(c, g)
			mustPG(t, err)
			ob, err := s.Bind(c, other, "subscribe", Subscription{Target: p.Destination}, time.Minute)
			mustPG(t, err)
			f.exec("UPDATE tasks SET current_dispatch_id=NULL,current_dispatch_generation=NULL WHERE owner_id=$1", a.OwnerID)
			v, err := s.Offer(c, f.scheduler(a), a, time.Minute)
			mustPG(t, err)
			f.req.DispatchID = v.Dispatch
			empty := func(who ProjectSubscriptionActor) {
				t.Helper()
				if got, _, _, e := s.Dequeue(c, who); !errors.Is(e, sql.ErrNoRows) || got.Dispatch != "" {
					t.Fatalf("unexpected delivery %+v %v", got, e)
				}
			}
			var event model.ID
			receive := func() {
				t.Helper()
				got, current, id, e := s.Dequeue(c, p)
				mustPG(t, e)
				if got != v || current != b || id == "" || event != "" && event != id {
					t.Fatal(got, current, id)
				}
				event = id
			}
			if mode == "pending" {
				// Another principal with the same project and endpoint cannot
				// inherit this delivery even at the same subscription revision.
				alt := p
				alt.AgentID, alt.GrantID, alt.CredentialID = fixtureID(t), fixtureID(t), fixtureID(t)
				cred := f.cred
				cred.SubjectKey, cred.CredentialID = subjectKey(alt.AgentID), alt.CredentialID
				_, _, err = s.SetCredentialCeiling(c, cred)
				mustPG(t, err)
				grant := f.grant
				grant.AgentID, grant.GrantID = alt.AgentID, alt.GrantID
				_, err = s.CreateGrant(c, grant)
				mustPG(t, err)
				_, err = s.Bind(c, alt, "subscribe", Subscription{Target: p.Destination}, time.Minute)
				mustPG(t, err)
				empty(alt)
				moved := p
				moved.Destination = "another-endpoint"
				_, err = s.Bind(c, moved, "subscribe", Subscription{Target: moved.Destination}, time.Minute)
				mustPG(t, err)
				empty(moved)
			} else {
				receive()
			}
			if mode == "rebind" {
				b = bind("unsubscribe", b)
				f.exec("UPDATE wake_outbox SET next_attempt_at=now() WHERE owner_id=$1 AND destination_key=$2", a.OwnerID, string(b.ID))
				empty(p)
				if next := bind("subscribe", b); next.ID == b.ID {
					t.Fatal("reused route")
				}
				if s.Acknowledge(c, p, event, b.ID) == nil {
					t.Fatal("retired route accepted acknowledgement")
				}
			} else {
				ack := make(chan error, 1)
				if mode == "ackRace" {
					go func(id model.ID) { ack <- f.second.Acknowledge(c, p, event, id) }(b.ID)
				}
				b = bind("renew", b)
				if mode == "pending" {
					// Recover the committed revision before the first delivery.
					if current := bind("", Subscription{}); current != b {
						t.Fatal("current binding changed during recovery")
					}
				}
				if mode == "ackRace" {
					mustPG(t, <-ack)
				}
				ob, err = s.Bind(c, other, "renew", ob, time.Minute)
				mustPG(t, err)
				if ob.Revision != b.Revision {
					t.Fatal("different revisions")
				}
				empty(other)
				if mode == "retry" {
					empty(p)
				}
			}
			list, err := s.Assignments(c, p, v.Dispatch)
			mustPG(t, err)
			if len(list) != 1 || list[0] != v {
				t.Fatal(list)
			}
			due := func() {
				f.exec("UPDATE wake_outbox SET next_attempt_at=now() WHERE owner_id=$1 AND destination_key=$2", a.OwnerID, string(b.ID))
			}
			due()
			if mode != "rebind" {
				if mode == "ackRace" {
					empty(p)
				}
				if mode != "ackRace" {
					receive()
				}
				if s.Acknowledge(c, other, event, b.ID) == nil {
					t.Fatal("other project acknowledged")
				}
				for range 2 {
					mustPG(t, s.Acknowledge(c, p, event, b.ID))
				}
				due()
			}
			empty(p)
			f.claim(false)
		})
	}
}
