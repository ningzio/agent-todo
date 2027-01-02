package harness

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestRawEventLoggerRedactsBeforeWriting(t *testing.T) {
	path := filepath.Join(t.TempDir(), "raw.ndjson")
	logger, err := NewRawEventLogger(path, 4096, 2)
	if err != nil {
		t.Fatalf("NewRawEventLogger() error = %v", err)
	}
	pat := "ghp_" + strings.Repeat("d", 36)
	raw := `{"jsonrpc":"2.0","method":"notification","params":{"Authorization":"Bearer ` + pat + `","access_token":"private-value"}}`
	if err := logger.WriteRaw([]byte(raw)); err != nil {
		t.Fatalf("WriteRaw() error = %v", err)
	}
	if err := logger.WriteOutput(OutputStderr, []byte("Authorization: Basic private-header-value")); err != nil {
		t.Fatalf("WriteOutput() error = %v", err)
	}
	if err := logger.Close(); err != nil {
		t.Fatalf("Close() error = %v", err)
	}
	contents, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("ReadFile() error = %v", err)
	}
	for _, forbidden := range []string{pat, "private-value", "private-header-value"} {
		if strings.Contains(string(contents), forbidden) {
			t.Fatalf("log contains sensitive value %q", forbidden)
		}
	}
	if !strings.Contains(string(contents), "[REDACTED]") {
		t.Fatalf("log does not contain redaction marker: %s", contents)
	}
	info, err := os.Stat(path)
	if err != nil {
		t.Fatalf("Stat() error = %v", err)
	}
	if info.Mode().Perm() != 0o600 {
		t.Fatalf("raw log permissions = %o, want 600", info.Mode().Perm())
	}
}

func TestRawEventLoggerRotationKeepsConfiguredBound(t *testing.T) {
	path := filepath.Join(t.TempDir(), "raw.ndjson")
	const maxBytes = 80
	logger, err := NewRawEventLogger(path, maxBytes, 1)
	if err != nil {
		t.Fatalf("NewRawEventLogger() error = %v", err)
	}
	for index := range 8 {
		record := `{"event":"progress","message":"` + strings.Repeat("x", 24) + `","n":` + string(rune('0'+index)) + `}`
		if err := logger.WriteRaw([]byte(record)); err != nil {
			t.Fatalf("WriteRaw(%d) error = %v", index, err)
		}
	}
	if err := logger.Close(); err != nil {
		t.Fatalf("Close() error = %v", err)
	}
	for _, candidate := range []string{path, path + ".1"} {
		info, err := os.Stat(candidate)
		if err != nil {
			t.Fatalf("Stat(%q) error = %v", candidate, err)
		}
		if info.Size() > maxBytes {
			t.Fatalf("log file %q has %d bytes, maximum is %d", candidate, info.Size(), maxBytes)
		}
	}
	if _, err := os.Stat(path + ".2"); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("unexpected backup outside retention bound, Stat error = %v", err)
	}
	if _, err := os.Stat(path + ".1"); err != nil {
		t.Fatalf("expected one rotated backup: %v", err)
	}
}

func TestRawEventLoggerRejectsInvalidOrOversizedRecord(t *testing.T) {
	path := filepath.Join(t.TempDir(), "raw.ndjson")
	logger, err := NewRawEventLogger(path, 40, 0)
	if err != nil {
		t.Fatalf("NewRawEventLogger() error = %v", err)
	}
	defer func() {
		if err := logger.Close(); err != nil {
			t.Errorf("Close() error = %v", err)
		}
	}()
	if err := logger.WriteRaw([]byte("not json")); err == nil {
		t.Fatal("invalid JSON should be rejected")
	}
	if err := logger.WriteRaw([]byte(`{"message":"` + strings.Repeat("x", 64) + `"}`)); !errors.Is(err, ErrRawLogRecordTooLarge) {
		t.Fatalf("WriteRaw() error = %v, want ErrRawLogRecordTooLarge", err)
	}
}

func TestRawEventLoggerRejectsSymlinkPath(t *testing.T) {
	directory := t.TempDir()
	target := filepath.Join(directory, "target")
	if err := os.WriteFile(target, []byte("untouched"), 0o600); err != nil {
		t.Fatalf("WriteFile() error = %v", err)
	}
	path := filepath.Join(directory, "raw.ndjson")
	if err := os.Symlink(target, path); err != nil {
		t.Skipf("symlinks unavailable: %v", err)
	}
	if _, err := NewRawEventLogger(path, 100, 1); err == nil {
		t.Fatal("logger must reject a symlink path")
	}
	contents, err := os.ReadFile(target)
	if err != nil {
		t.Fatalf("ReadFile() error = %v", err)
	}
	if string(contents) != "untouched" {
		t.Fatalf("symlink target changed: %q", contents)
	}
}
