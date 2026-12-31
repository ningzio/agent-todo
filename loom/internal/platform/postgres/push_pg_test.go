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
			sub, err := s.Bind(c, a, "subscribe", Subscription{Target: "fixture"}, time.Minute)
			mustPG(t, err)
			sub, err = s.Bind(c, a, "renew", sub, time.Minute)
			mustPG(t, err)
			got, err := s.Bind(c, a, "", Subscription{}, 0)
			mustPG(t, err)
			if got != sub || sub.Revision != 2 {
				t.Fatal(got)
			}
			v, err := s.Offer(c, a, time.Minute)
			mustPG(t, err)
			f.req.DispatchID = v.Dispatch
			ok, err := s.PullCandidate(c, a)
			mustPG(t, err)
			if ok {
				t.Fatal("push eligible for pull")
			}
			switch mode {
			case "renew":
				_, err = s.Bind(c, a, "renew", sub, time.Minute)
				mustPG(t, err)
			case "unsubscribe":
				_, err = s.Bind(c, a, "unsubscribe", sub, 0)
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
			sent, b, event, e := s.Dequeue(c, a)
			if mode != "signed" {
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
					list, e := s.Assignments(c, a, id)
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
			raw, e := json.Marshal(envelope.Message{Owner: v.Owner, Project: v.Project, Task: v.Task, Dispatch: v.Dispatch, Subscription: b.ID, Event: event, Generation: 1, Revision: 2, Epoch: v.Epoch, Sent: now})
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
			mustPG(t, s.Acknowledge(c, a, event, b.ID))
			_, err = s.ReportProgress(c, a, f.req.LeaseID, "progress", 1)
			mustPG(t, err)
			_, err = s.SubmitResult(c, a, f.req.LeaseID, f.result, "done", json.RawMessage(`{"ok":true}`))
			mustPG(t, err)
			f.read("signed synthetic")
		})
	}
}
