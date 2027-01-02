package artifacts

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

var testLimits = Limits{MaxFileBytes: 16, MaxTotalBytes: 32}

func TestPrepareInputsSanitizesTraversalAndWritesReadOnlyManifest(t *testing.T) {
	workspace := t.TempDir()
	content := []byte("verified input")
	input := makeInput("artifact-1", "../../escape.txt", content, "text/plain")
	entries, err := PrepareInputs(context.Background(), workspace, []Input{input}, testLimits, func(_ context.Context, requested Input) (io.ReadCloser, error) {
		if requested.ArtifactID != input.ArtifactID {
			t.Fatalf("unexpected fetched artifact %q", requested.ArtifactID)
		}
		return io.NopCloser(bytes.NewReader(content)), nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 1 || entries[0].Name != "escape.txt" {
		t.Fatalf("unexpected entries: %#v", entries)
	}
	inputDir := filepath.Join(workspace, ".loom", "inputs")
	installed := filepath.Join(inputDir, entries[0].Name)
	got, err := os.ReadFile(installed)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, content) {
		t.Fatalf("installed input = %q", got)
	}
	info, err := os.Stat(installed)
	if err != nil {
		t.Fatal(err)
	}
	if info.Mode().Perm() != 0o444 {
		t.Fatalf("input mode = %o, want 444", info.Mode().Perm())
	}
	if _, err := os.Stat(filepath.Join(workspace, "escape.txt")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("path traversal created an outside file, stat error %v", err)
	}
	manifestInfo, err := os.Stat(filepath.Join(inputDir, "manifest.json"))
	if err != nil {
		t.Fatal(err)
	}
	if manifestInfo.Mode().Perm() != 0o444 {
		t.Fatalf("manifest mode = %o, want 444", manifestInfo.Mode().Perm())
	}
	manifestBytes, err := os.ReadFile(filepath.Join(inputDir, "manifest.json"))
	if err != nil {
		t.Fatal(err)
	}
	var manifest Manifest
	if err := json.Unmarshal(manifestBytes, &manifest); err != nil {
		t.Fatal(err)
	}
	if len(manifest.Artifacts) != 1 || manifest.Artifacts[0].ArtifactID != input.ArtifactID ||
		manifest.Artifacts[0].SHA256 != input.SHA256 || manifest.Artifacts[0].SizeBytes != int64(len(content)) ||
		manifest.Artifacts[0].MediaType != input.MediaType {
		t.Fatalf("manifest metadata mismatch: %#v", manifest)
	}
}

func TestPrepareInputsPrefixesDuplicateNamesWithArtifactID(t *testing.T) {
	workspace := t.TempDir()
	contents := map[string][]byte{
		"artifact-a": []byte("first"),
		"artifact-b": []byte("second"),
	}
	inputs := []Input{
		makeInput("artifact-a", "shared.txt", contents["artifact-a"], "text/plain"),
		makeInput("artifact-b", "shared.txt", contents["artifact-b"], "text/plain"),
	}
	entries, err := PrepareInputs(context.Background(), workspace, inputs, testLimits, func(_ context.Context, input Input) (io.ReadCloser, error) {
		return io.NopCloser(bytes.NewReader(contents[input.ArtifactID])), nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 2 || !strings.HasPrefix(entries[0].Name, "artifact-a_") || !strings.HasPrefix(entries[1].Name, "artifact-b_") {
		t.Fatalf("duplicate filenames were not artifact-prefixed: %#v", entries)
	}
	if entries[0].Name == entries[1].Name {
		t.Fatalf("duplicate filenames collided: %#v", entries)
	}
}

func TestPrepareInputsRejectsSHA256MismatchWithoutPublishing(t *testing.T) {
	workspace := t.TempDir()
	input := makeInput("artifact-tamper", "document.txt", []byte("expected"), "text/plain")
	_, err := PrepareInputs(context.Background(), workspace, []Input{input}, testLimits, func(context.Context, Input) (io.ReadCloser, error) {
		return io.NopCloser(strings.NewReader("tampered")), nil
	})
	if !errors.Is(err, ErrIntegrity) {
		t.Fatalf("expected integrity error, got %v", err)
	}
	if _, err := os.Stat(filepath.Join(workspace, ".loom", "inputs")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("failed input set was published, stat error %v", err)
	}
}

func TestPrepareInputsRejectsInputQuota(t *testing.T) {
	workspace := t.TempDir()
	content := []byte("0123456789abcdefg")
	input := makeInput("too-large", "large.bin", content, "application/octet-stream")
	fetched := false
	_, err := PrepareInputs(context.Background(), workspace, []Input{input}, testLimits, func(context.Context, Input) (io.ReadCloser, error) {
		fetched = true
		return io.NopCloser(bytes.NewReader(content)), nil
	})
	if !errors.Is(err, ErrQuota) || fetched {
		t.Fatalf("quota check did not reject before fetch, err=%v fetched=%v", err, fetched)
	}
}

func TestCollectOutputsUploadsThenReturnsArtifactReferences(t *testing.T) {
	workspace := t.TempDir()
	outputPath := filepath.Join(workspace, ".loom", "outputs", "reports", "result.txt")
	if err := os.MkdirAll(filepath.Dir(outputPath), 0o700); err != nil {
		t.Fatal(err)
	}
	content := []byte("output result")
	if err := os.WriteFile(outputPath, content, 0o600); err != nil {
		t.Fatal(err)
	}
	var uploads int
	references, err := CollectOutputs(context.Background(), workspace, testLimits, func(_ context.Context, mediaType string, data []byte) (UploadedArtifact, error) {
		uploads++
		if mediaType != outputMediaType("reports/result.txt") || !bytes.Equal(data, content) {
			t.Fatalf("unexpected upload payload: type=%q data=%q", mediaType, data)
		}
		digest := sha256.Sum256(data)
		return UploadedArtifact{ArtifactID: "artifact-result", SHA256: hex.EncodeToString(digest[:]), SizeBytes: int64(len(data)), MediaType: mediaType}, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if uploads != 1 || len(references) != 1 {
		t.Fatalf("uploads=%d references=%#v", uploads, references)
	}
	if references[0].ArtifactID != "artifact-result" || references[0].Role != "output" || references[0].Name != "reports/result.txt" || references[0].SizeBytes != int64(len(content)) {
		t.Fatalf("reference mismatch: %#v", references[0])
	}
}

func TestCollectOutputsRejectsSymlinkEscapeBeforeUpload(t *testing.T) {
	workspace := t.TempDir()
	outside := filepath.Join(t.TempDir(), "host-file.txt")
	if err := os.WriteFile(outside, []byte("host secret"), 0o600); err != nil {
		t.Fatal(err)
	}
	outputs := filepath.Join(workspace, ".loom", "outputs")
	if err := os.MkdirAll(outputs, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(outside, filepath.Join(outputs, "escape.txt")); err != nil {
		t.Fatal(err)
	}
	var uploads int
	_, err := CollectOutputs(context.Background(), workspace, testLimits, func(context.Context, string, []byte) (UploadedArtifact, error) {
		uploads++
		return UploadedArtifact{}, nil
	})
	if !errors.Is(err, ErrSymlink) || uploads != 0 {
		t.Fatalf("symlink escape was not rejected before upload, err=%v uploads=%d", err, uploads)
	}
}

func TestCollectOutputsRejectsNestedSymlinkAndSymlinkedOutputRoot(t *testing.T) {
	workspace := t.TempDir()
	outputs := filepath.Join(workspace, ".loom", "outputs")
	if err := os.MkdirAll(filepath.Join(outputs, "nested"), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink("../nested", filepath.Join(outputs, "nested-link")); err != nil {
		t.Fatal(err)
	}
	_, err := CollectOutputs(context.Background(), workspace, testLimits, func(context.Context, string, []byte) (UploadedArtifact, error) {
		t.Fatal("upload called for symlink output")
		return UploadedArtifact{}, nil
	})
	if !errors.Is(err, ErrSymlink) {
		t.Fatalf("expected nested symlink rejection, got %v", err)
	}

	secondWorkspace := t.TempDir()
	outside := t.TempDir()
	if err := os.MkdirAll(filepath.Join(outside, "outputs"), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(outside, filepath.Join(secondWorkspace, ".loom")); err != nil {
		t.Fatal(err)
	}
	_, err = CollectOutputs(context.Background(), secondWorkspace, testLimits, func(context.Context, string, []byte) (UploadedArtifact, error) {
		t.Fatal("upload called through symlinked .loom")
		return UploadedArtifact{}, nil
	})
	if !errors.Is(err, ErrSymlink) {
		t.Fatalf("expected symlinked .loom rejection, got %v", err)
	}
}

func TestCollectOutputsRejectsSingleAndTotalQuotaBeforeUpload(t *testing.T) {
	t.Run("single file", func(t *testing.T) {
		workspace := t.TempDir()
		writeOutput(t, workspace, "large.bin", []byte("12345678901234567"))
		assertNoQuotaUploads(t, workspace, testLimits)
	})
	t.Run("total", func(t *testing.T) {
		workspace := t.TempDir()
		writeOutput(t, workspace, "one.bin", []byte("1234567890123456"))
		writeOutput(t, workspace, "two.bin", []byte("abcdefghijklmnop"))
		assertNoQuotaUploads(t, workspace, Limits{MaxFileBytes: 16, MaxTotalBytes: 31})
	})
}

func TestCollectOutputsRejectsUploaderMetadataMismatch(t *testing.T) {
	workspace := t.TempDir()
	writeOutput(t, workspace, "result.bin", []byte("result"))
	_, err := CollectOutputs(context.Background(), workspace, testLimits, func(context.Context, string, []byte) (UploadedArtifact, error) {
		return UploadedArtifact{ArtifactID: "artifact-result", SHA256: strings.Repeat("0", 64), SizeBytes: 6, MediaType: "application/octet-stream"}, nil
	})
	if !errors.Is(err, ErrIntegrity) {
		t.Fatalf("expected uploader metadata mismatch, got %v", err)
	}
}

func TestCollectOutputsMissingDirectoryReturnsEmpty(t *testing.T) {
	workspace := t.TempDir()
	references, err := CollectOutputs(context.Background(), workspace, testLimits, func(context.Context, string, []byte) (UploadedArtifact, error) {
		t.Fatal("upload called without output directory")
		return UploadedArtifact{}, nil
	})
	if err != nil || len(references) != 0 {
		t.Fatalf("missing output directory = %#v, %v", references, err)
	}
}

func makeInput(id, name string, content []byte, mediaType string) Input {
	digest := sha256.Sum256(content)
	return Input{ArtifactID: id, SHA256: hex.EncodeToString(digest[:]), SizeBytes: int64(len(content)), MediaType: mediaType, Name: name}
}

func writeOutput(t *testing.T, workspace, name string, content []byte) {
	t.Helper()
	path := filepath.Join(workspace, ".loom", "outputs", name)
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, content, 0o600); err != nil {
		t.Fatal(err)
	}
}

func assertNoQuotaUploads(t *testing.T, workspace string, limits Limits) {
	t.Helper()
	uploads := 0
	_, err := CollectOutputs(context.Background(), workspace, limits, func(context.Context, string, []byte) (UploadedArtifact, error) {
		uploads++
		return UploadedArtifact{}, nil
	})
	if !errors.Is(err, ErrQuota) || uploads != 0 {
		t.Fatalf("quota was not rejected before upload, err=%v uploads=%d", err, uploads)
	}
}
