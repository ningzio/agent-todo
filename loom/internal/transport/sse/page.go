// Package sse frames one bounded, independently authorized event batch.
package sse

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net/http"

	"github.com/ningzio/agent-todo/loom/internal/event"
)

// Handler takes the authenticated session from the trusted host.
func Handler(read func(context.Context, event.Position) (event.Page, error)) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		var pos event.Position
		if cursor := r.Header.Get("Last-Event-ID"); cursor != "" {
			raw, err := base64.RawURLEncoding.DecodeString(cursor)
			if err != nil || json.Unmarshal(raw, &pos) != nil || pos.Sequence <= 0 {
				http.Error(w, "cursor_reset_required", http.StatusConflict)
				return
			}
		}
		page, err := read(r.Context(), pos)
		if err != nil {
			http.Error(w, "cursor_reset_required", http.StatusConflict)
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		for _, n := range page.Events {
			pos = page.Next
			pos.Sequence = n.Sequence
			id, e := json.Marshal(pos)
			if e != nil {
				return
			}
			b, e := json.Marshal(struct{ ID, Kind string }{string(n.ID), n.Kind})
			if e != nil {
				return
			}
			if _, e = fmt.Fprintf(w, "id: %s\ndata: %s\n\n", base64.RawURLEncoding.EncodeToString(id), b); e != nil {
				return
			}
		}
	}
}
