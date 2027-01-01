package blobstore

import (
	"bytes"
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"testing"
)

func TestLocalPutOpenAndDeduplicate(t *testing.T) {
	store, err := NewLocal(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	want := []byte("loom artifact\n")
	first, err := store.Put(context.Background(), bytes.NewReader(want), "text/plain", 1024)
	if err != nil {
		t.Fatal(err)
	}
	if len(first.Digest) != 64 || first.Size != int64(len(want)) || first.MediaType != "text/plain" {
		t.Fatalf("unexpected metadata: %+v", first)
	}
	second, err := store.Put(context.Background(), bytes.NewReader(want), "text/plain", 1024)
	if err != nil || second != first {
		t.Fatalf("deduplicated put = %+v, %v", second, err)
	}
	reader, got, err := store.Open(context.Background(), first.Digest)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = reader.Close() }()
	content, err := io.ReadAll(reader)
	if err != nil || got.Digest != first.Digest || !bytes.Equal(content, want) {
		t.Fatalf("open = %q, %+v, %v", content, got, err)
	}
}

func TestLocalRejectsOversizeInvalidDigestAndCorruptObject(t *testing.T) {
	root := t.TempDir()
	store, err := NewLocal(root)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.Put(context.Background(), bytes.NewReader([]byte("too big")), "text/plain", 2); !errors.Is(err, ErrTooLarge) {
		t.Fatalf("oversize put error = %v", err)
	}
	if _, _, err := store.Open(context.Background(), "../../etc/passwd"); !errors.Is(err, ErrInvalidDigest) {
		t.Fatalf("invalid digest error = %v", err)
	}
	content := []byte("good")
	object, err := store.Put(context.Background(), bytes.NewReader(content), "text/plain", 16)
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(root, object.Digest[:2], object.Digest[2:])
	if err := os.WriteFile(path, []byte("bad!"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, _, err := store.Open(context.Background(), object.Digest); !errors.Is(err, ErrIntegrity) {
		t.Fatalf("corrupt object error = %v", err)
	}
}

func TestLocalPutHonorsCancelledContext(t *testing.T) {
	store, err := NewLocal(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := store.Put(ctx, bytes.NewReader([]byte("x")), "application/octet-stream", 8); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled put error = %v", err)
	}
}
