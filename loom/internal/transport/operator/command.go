// Package operator defines the P0 local control socket protocol. Hosts bind
// each private socket to one preauthorized identity and one target.
package operator

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"time"
)

type (
	Command struct{ Action, Approval string }
	Reply   struct {
		OK      bool
		Message string
	}
)

func (c Command) Valid() bool {
	switch c.Action {
	case "status", "candidates":
		return c.Approval == ""
	case "unblock", "cancel", "rework", "revoke", "reconcile":
		return c.Approval != ""
	default:
		return false
	}
}

func Call(path string, c Command) (Reply, error) {
	conn, e := net.DialTimeout("unix", path, 3*time.Second)
	if e != nil {
		return Reply{}, e
	}
	defer func() { _ = conn.Close() }()
	if e = conn.SetDeadline(time.Now().Add(5 * time.Second)); e != nil {
		return Reply{}, e
	}
	if e = json.NewEncoder(conn).Encode(c); e != nil {
		return Reply{}, e
	}
	var r Reply
	e = json.NewDecoder(io.LimitReader(conn, 8192)).Decode(&r)
	return r, e
}

func ServeOne(ctx context.Context, conn net.Conn, handle func(context.Context, Command) (string, error)) error {
	defer func() { _ = conn.Close() }()
	if e := conn.SetDeadline(time.Now().Add(5 * time.Second)); e != nil {
		return e
	}
	var cmd Command
	d := json.NewDecoder(io.LimitReader(conn, 4096))
	d.DisallowUnknownFields()
	if e := d.Decode(&cmd); e != nil {
		return e
	}
	msg, err := "", errors.New("denied")
	if cmd.Valid() {
		msg, err = handle(ctx, cmd)
	}
	if err != nil {
		msg = "blocked"
	}
	return json.NewEncoder(conn).Encode(Reply{OK: err == nil, Message: msg})
}
