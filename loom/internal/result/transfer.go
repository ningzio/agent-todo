package result

import (
	"bytes"
	"crypto/sha256"
	"errors"

	"github.com/ningzio/agent-todo/loom/model"
)

type (
	Object struct {
		Owner, Artifact model.ID
		Version         string
		Size            int
		Digest          [32]byte
	}
	Chunk struct {
		Object               Object
		Offset, Length, Next int
		Bytes                []byte
		Digest               [32]byte
		EOF                  bool
	}
	Transfer struct {
		object   Object
		buf      []byte
		limit    int
		complete bool
	}
)

var ErrIntegrity = errors.New("artifact_integrity_error")

func Resume(o Object, prefix []byte, verified [32]byte, limit int) (*Transfer, error) {
	if o.Owner == "" || o.Artifact == "" || o.Version == "" || limit <= 0 || len(prefix) > o.Size || sha256.Sum256(prefix) != verified {
		return nil, ErrIntegrity
	}
	complete := len(prefix) == o.Size
	if complete && verified != o.Digest {
		return nil, ErrIntegrity
	}
	return &Transfer{o, bytes.Clone(prefix), limit, complete}, nil
}
func (t *Transfer) Offset() int { return len(t.buf) }
func (t *Transfer) Append(c Chunk) error {
	if c.Object != t.object || c.Offset < 0 || c.Offset > len(t.buf) || c.Length <= 0 || c.Length > t.limit || c.Length != len(c.Bytes) || c.Length > t.object.Size-c.Offset || c.Next != c.Offset+c.Length || c.EOF != (c.Next == t.object.Size) || sha256.Sum256(c.Bytes) != c.Digest {
		return ErrIntegrity
	}
	if c.Offset < len(t.buf) {
		if c.Next <= len(t.buf) && bytes.Equal(t.buf[c.Offset:c.Next], c.Bytes) {
			return nil
		}
		return ErrIntegrity
	}
	candidate := append(t.buf, c.Bytes...)
	if c.EOF && sha256.Sum256(candidate) != t.object.Digest {
		return ErrIntegrity
	}
	t.buf = candidate
	t.complete = c.EOF
	return nil
}

func (t *Transfer) Finish() ([]byte, error) {
	if !t.complete {
		return nil, ErrIntegrity
	}
	return bytes.Clone(t.buf), nil
}
