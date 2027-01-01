package result

import (
	"context"
	"io"
)

// BlobObject is immutable metadata for one content-addressed artifact.
// The reference is stable across local and object-store implementations.
type BlobObject struct {
	Digest    string `json:"sha256"`
	Size      int64  `json:"size_bytes"`
	MediaType string `json:"media_type"`
}

// BlobStore is the kernel-facing attachment port. Implementations may use a
// local filesystem or an S3-compatible object store without changing Result
// lifecycle semantics.
type BlobStore interface {
	Put(context.Context, io.Reader, string, int64) (BlobObject, error)
	Open(context.Context, string) (io.ReadCloser, BlobObject, error)
	Delete(context.Context, string) error
}
