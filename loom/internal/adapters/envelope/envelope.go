// Package envelope implements the local synthetic callback contract only.
package envelope

import (
	"crypto/ed25519"
	"encoding/json"
	"errors"
	"time"

	"github.com/ningzio/agent-todo/loom/model"
)

type Message struct {
	Owner, Project, Task, Dispatch, Subscription, Event model.ID
	Generation, Revision                                model.Generation
	Epoch                                               string
	Sent                                                time.Time
}

// Verify checks the original bytes. Duplicate events within the window must
// use the same command key and exact dispatch at the recipient.
func Verify(key ed25519.PublicKey, raw, sig []byte, owner model.ID, now time.Time, window time.Duration) (Message, error) {
	var m Message
	if len(key) != ed25519.PublicKeySize || !ed25519.Verify(key, raw, sig) || json.Unmarshal(raw, &m) != nil || m.Owner != owner || owner == "" || m.Project == "" || m.Task == "" || m.Dispatch == "" || m.Subscription == "" || m.Event == "" || m.Generation <= 0 || m.Revision <= 0 || m.Epoch == "" || m.Sent.After(now) || now.Sub(m.Sent) >= window {
		return Message{}, errors.New("invalid callback")
	}
	return m, nil
}
