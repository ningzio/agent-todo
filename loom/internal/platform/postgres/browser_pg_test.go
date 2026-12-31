//go:build pg

package postgres

import (
	"testing"

	"github.com/ningzio/agent-todo/loom/model"
)

func TestBrowserAdmission(t *testing.T) {
	f := scenario(t)
	a := f.req.Actor
	f.exec(`UPDATE task_defs SET pin=jsonb_build_object('agent_id',$2::text),capability_requirements='[{"Width":390,"Height":844,"Theme":"dark","NetworkCount":true}]' WHERE owner_id=$1`, a.OwnerID, string(a.AgentID))
	for _, caps := range []string{`{"browser.viewport.fixed":true,"browser.theme":true}`, `{"browser.viewport.fixed":true,"browser.theme":true,"browser.network-count":null}`, `{"browser.viewport.fixed":true,"browser.theme":true,"browser.network-count":"true"}`} {
		f.exec("UPDATE agent_cards SET capabilities=$2 WHERE owner_id=$1", a.OwnerID, caps)
		r, e := f.first.Claim(f.ctx, f.req)
		f.reject("capability", e, model.ErrorPermissionDenied, r)
	}
	if f.number("SELECT count(*) FROM attempts WHERE owner_id=$1", a.OwnerID) != 0 {
		t.Fatal("browser started")
	}
	f.exec(`UPDATE agent_cards SET capabilities='{"browser.viewport.fixed":true,"browser.theme":true,"browser.network-count":true}' WHERE owner_id=$1`, a.OwnerID)
	f.claim(true)
}
