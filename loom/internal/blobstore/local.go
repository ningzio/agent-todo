package blobstore

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"

	"github.com/ningzio/agent-todo/loom/internal/result"
)

var (
	ErrInvalidDigest = errors.New("invalid blob digest")
	ErrIntegrity     = errors.New("blob integrity check failed")
	ErrTooLarge      = errors.New("blob exceeds configured size limit")
	ErrNotFound      = errors.New("blob not found")
)

type Local struct {
	root string
}

var _ result.BlobStore = (*Local)(nil)

func NewLocal(root string) (*Local, error) {
	if strings.TrimSpace(root) == "" {
		return nil, errors.New("blob root is required")
	}
	absolute, err := filepath.Abs(root)
	if err != nil {
		return nil, fmt.Errorf("resolve blob root: %w", err)
	}
	if err := os.MkdirAll(absolute, 0o700); err != nil {
		return nil, fmt.Errorf("create blob root: %w", err)
	}
	return &Local{root: absolute}, nil
}

func (store *Local) Put(ctx context.Context, source io.Reader, mediaType string, maxBytes int64) (result.BlobObject, error) {
	if source == nil || maxBytes < 0 || strings.TrimSpace(mediaType) == "" || strings.TrimSpace(mediaType) != mediaType {
		return result.BlobObject{}, errors.New("blob content, media type, and non-negative size limit are required")
	}
	if err := ctx.Err(); err != nil {
		return result.BlobObject{}, err
	}
	content, err := io.ReadAll(io.LimitReader(source, maxBytes+1))
	if err != nil {
		return result.BlobObject{}, fmt.Errorf("read blob: %w", err)
	}
	if int64(len(content)) > maxBytes {
		return result.BlobObject{}, ErrTooLarge
	}
	if err := ctx.Err(); err != nil {
		return result.BlobObject{}, err
	}
	digestBytes := sha256.Sum256(content)
	digest := hex.EncodeToString(digestBytes[:])
	destination := store.path(digest)
	if err := os.MkdirAll(filepath.Dir(destination), 0o700); err != nil {
		return result.BlobObject{}, fmt.Errorf("create blob shard: %w", err)
	}
	if existing, err := os.ReadFile(destination); err == nil {
		if sha256.Sum256(existing) != digestBytes || !equalBytes(existing, content) {
			return result.BlobObject{}, ErrIntegrity
		}
		return result.BlobObject{Digest: digest, Size: int64(len(content)), MediaType: mediaType}, nil
	} else if !errors.Is(err, os.ErrNotExist) {
		return result.BlobObject{}, fmt.Errorf("check existing blob: %w", err)
	}
	temporary, err := os.CreateTemp(filepath.Dir(destination), ".loom-blob-*")
	if err != nil {
		return result.BlobObject{}, fmt.Errorf("create temporary blob: %w", err)
	}
	temporaryName := temporary.Name()
	defer func() { _ = os.Remove(temporaryName) }()
	if err := temporary.Chmod(0o600); err != nil {
		_ = temporary.Close()
		return result.BlobObject{}, fmt.Errorf("set blob permissions: %w", err)
	}
	if _, err := temporary.Write(content); err != nil {
		_ = temporary.Close()
		return result.BlobObject{}, fmt.Errorf("write temporary blob: %w", err)
	}
	if err := temporary.Sync(); err != nil {
		_ = temporary.Close()
		return result.BlobObject{}, fmt.Errorf("sync temporary blob: %w", err)
	}
	if err := temporary.Close(); err != nil {
		return result.BlobObject{}, fmt.Errorf("close temporary blob: %w", err)
	}
	if err := ctx.Err(); err != nil {
		return result.BlobObject{}, err
	}
	if err := os.Rename(temporaryName, destination); err != nil {
		if existing, readErr := os.ReadFile(destination); readErr == nil && sha256.Sum256(existing) == digestBytes && equalBytes(existing, content) {
			return result.BlobObject{Digest: digest, Size: int64(len(content)), MediaType: mediaType}, nil
		}
		return result.BlobObject{}, fmt.Errorf("publish blob: %w", err)
	}
	return result.BlobObject{Digest: digest, Size: int64(len(content)), MediaType: mediaType}, nil
}

func (store *Local) Open(ctx context.Context, digest string) (io.ReadCloser, result.BlobObject, error) {
	if !validDigest(digest) {
		return nil, result.BlobObject{}, ErrInvalidDigest
	}
	if err := ctx.Err(); err != nil {
		return nil, result.BlobObject{}, err
	}
	path := store.path(digest)
	file, err := os.Open(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil, result.BlobObject{}, ErrNotFound
	}
	if err != nil {
		return nil, result.BlobObject{}, fmt.Errorf("open blob: %w", err)
	}
	info, err := file.Stat()
	if err != nil {
		_ = file.Close()
		return nil, result.BlobObject{}, fmt.Errorf("stat blob: %w", err)
	}
	content, err := io.ReadAll(file)
	if err != nil {
		_ = file.Close()
		return nil, result.BlobObject{}, fmt.Errorf("verify blob: %w", err)
	}
	if !info.Mode().IsRegular() || hex.EncodeToString(sha256Bytes(content)) != digest {
		_ = file.Close()
		return nil, result.BlobObject{}, ErrIntegrity
	}
	if _, err := file.Seek(0, io.SeekStart); err != nil {
		_ = file.Close()
		return nil, result.BlobObject{}, fmt.Errorf("rewind blob: %w", err)
	}
	return file, result.BlobObject{Digest: digest, Size: info.Size()}, nil
}

func (store *Local) Delete(ctx context.Context, digest string) error {
	if !validDigest(digest) {
		return ErrInvalidDigest
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := os.Remove(store.path(digest)); errors.Is(err, os.ErrNotExist) {
		return nil
	} else if err != nil {
		return fmt.Errorf("delete blob: %w", err)
	}
	return nil
}

func (store *Local) path(digest string) string {
	return filepath.Join(store.root, digest[:2], digest[2:])
}

func validDigest(digest string) bool {
	if len(digest) != 64 || strings.ToLower(digest) != digest {
		return false
	}
	_, err := hex.DecodeString(digest)
	return err == nil
}

func sha256Bytes(content []byte) []byte {
	digest := sha256.Sum256(content)
	return digest[:]
}

func equalBytes(left, right []byte) bool {
	if len(left) != len(right) {
		return false
	}
	for index := range left {
		if left[index] != right[index] {
			return false
		}
	}
	return true
}
