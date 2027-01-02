package harness

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"
)

var (
	ErrRawLogRecordTooLarge = errors.New("raw log record exceeds configured size limit")
	ErrEmptyRawLogRecord    = errors.New("raw log record is empty")
)

// RawEventLogger writes sanitized NDJSON with bounded file size and backup count.
type RawEventLogger struct {
	mu         sync.Mutex
	path       string
	maxBytes   int64
	maxBackups int
	file       *os.File
	fileSize   int64
	closed     bool
}

// NewRawEventLogger opens a private 0600 log file. maxBackups is the number of
// rotated files retained beside the active file, so total storage is bounded
// by maxBytes multiplied by maxBackups+1.
func NewRawEventLogger(path string, maxBytes int64, maxBackups int) (*RawEventLogger, error) {
	if path == "" {
		return nil, errors.New("raw log path is required")
	}
	if maxBytes < 1 {
		return nil, errors.New("raw log max bytes must be positive")
	}
	if maxBackups < 0 || maxBackups > 100 {
		return nil, errors.New("raw log backup count must be between 0 and 100")
	}

	directory := filepath.Dir(path)
	if err := os.MkdirAll(directory, 0o700); err != nil {
		return nil, fmt.Errorf("create raw log directory: %w", err)
	}
	if info, err := os.Lstat(path); err == nil {
		if info.Mode()&os.ModeSymlink != 0 {
			return nil, errors.New("raw log path cannot be a symlink")
		}
		if !info.Mode().IsRegular() {
			return nil, errors.New("raw log path must be a regular file")
		}
		if info.Size() > maxBytes {
			return nil, errors.New("existing raw log exceeds configured size limit")
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return nil, fmt.Errorf("inspect raw log path: %w", err)
	}

	logger := &RawEventLogger{path: path, maxBytes: maxBytes, maxBackups: maxBackups}
	if err := logger.open(); err != nil {
		return nil, err
	}
	if err := logger.pruneBackups(); err != nil {
		_ = logger.Close()
		return nil, err
	}
	return logger, nil
}

// WriteRaw writes one JSON value as one sanitized NDJSON record.
func (l *RawEventLogger) WriteRaw(raw []byte) error {
	line := bytes.TrimRight(raw, "\r\n")
	if len(line) == 0 {
		return ErrEmptyRawLogRecord
	}
	if bytes.ContainsAny(line, "\r\n") {
		return errors.New("raw log record must fit on one line")
	}
	line = RedactSensitiveData(line)
	if !json.Valid(line) {
		return errors.New("raw log record must be valid JSON")
	}
	return l.writeLine(line)
}

// WriteOutput stores arbitrary stdout/stderr data in a JSON string field after
// redaction. It is useful for diagnostics that are not JSON-RPC frames.
func (l *RawEventLogger) WriteOutput(stream OutputStream, data []byte) error {
	if stream != OutputStdout && stream != OutputStderr {
		return errors.New("raw output stream must be stdout or stderr")
	}
	record := struct {
		Timestamp time.Time    `json:"timestamp"`
		Stream    OutputStream `json:"stream"`
		Data      string       `json:"data"`
	}{
		Timestamp: time.Now().UTC(),
		Stream:    stream,
		Data:      string(RedactSensitiveData(data)),
	}
	encoded, err := json.Marshal(record)
	if err != nil {
		return fmt.Errorf("encode raw output record: %w", err)
	}
	return l.writeLine(encoded)
}

// WriteEvent validates and stores a structured event using the same sanitizer.
func (l *RawEventLogger) WriteEvent(event Event) error {
	if err := event.Validate(); err != nil {
		return fmt.Errorf("invalid event: %w", err)
	}
	encoded, err := json.Marshal(event)
	if err != nil {
		return fmt.Errorf("encode event: %w", err)
	}
	return l.WriteRaw(encoded)
}

// Close closes the active log file. It is safe to call more than once.
func (l *RawEventLogger) Close() error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed {
		return nil
	}
	l.closed = true
	if l.file == nil {
		return nil
	}
	err := l.file.Close()
	l.file = nil
	return err
}

func (l *RawEventLogger) writeLine(line []byte) error {
	if int64(len(line)+1) > l.maxBytes {
		return ErrRawLogRecordTooLarge
	}
	line = append(append([]byte(nil), line...), '\n')
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed {
		return errors.New("raw event logger is closed")
	}
	if l.fileSize+int64(len(line)) > l.maxBytes {
		if err := l.rotate(); err != nil {
			return err
		}
	}
	written, err := l.file.Write(line)
	l.fileSize += int64(written)
	if err != nil {
		return fmt.Errorf("write raw event log: %w", err)
	}
	if written != len(line) {
		return errors.New("short write to raw event log")
	}
	return nil
}

func (l *RawEventLogger) open() error {
	file, err := os.OpenFile(l.path, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o600)
	if err != nil {
		return fmt.Errorf("open raw event log: %w", err)
	}
	if err := file.Chmod(0o600); err != nil {
		_ = file.Close()
		return fmt.Errorf("set raw event log permissions: %w", err)
	}
	info, err := file.Stat()
	if err != nil {
		_ = file.Close()
		return fmt.Errorf("stat raw event log: %w", err)
	}
	l.file = file
	l.fileSize = info.Size()
	return nil
}

func (l *RawEventLogger) rotate() error {
	if l.file != nil {
		if err := l.file.Close(); err != nil {
			return fmt.Errorf("close raw event log for rotation: %w", err)
		}
		l.file = nil
	}
	if l.maxBackups == 0 {
		if err := os.Remove(l.path); err != nil && !errors.Is(err, os.ErrNotExist) {
			return fmt.Errorf("remove raw event log during rotation: %w", err)
		}
	} else {
		oldest := backupPath(l.path, l.maxBackups)
		if err := os.Remove(oldest); err != nil && !errors.Is(err, os.ErrNotExist) {
			return fmt.Errorf("remove oldest raw event log backup: %w", err)
		}
		for index := l.maxBackups - 1; index >= 1; index-- {
			from := backupPath(l.path, index)
			to := backupPath(l.path, index+1)
			if err := os.Rename(from, to); err != nil && !errors.Is(err, os.ErrNotExist) {
				return fmt.Errorf("rotate raw event log backup: %w", err)
			}
		}
		if err := os.Rename(l.path, backupPath(l.path, 1)); err != nil && !errors.Is(err, os.ErrNotExist) {
			return fmt.Errorf("rotate active raw event log: %w", err)
		}
	}
	l.fileSize = 0
	return l.open()
}

func (l *RawEventLogger) pruneBackups() error {
	for index := 1; index <= l.maxBackups; index++ {
		path := backupPath(l.path, index)
		info, err := os.Lstat(path)
		if errors.Is(err, os.ErrNotExist) {
			continue
		}
		if err != nil {
			return fmt.Errorf("inspect raw event log backup: %w", err)
		}
		if info.Mode()&os.ModeSymlink != 0 || !info.Mode().IsRegular() || info.Size() > l.maxBytes {
			if err := os.Remove(path); err != nil {
				return fmt.Errorf("prune raw event log backup: %w", err)
			}
		}
	}
	for index := l.maxBackups + 1; index <= 101; index++ {
		if err := os.Remove(backupPath(l.path, index)); err != nil && !errors.Is(err, os.ErrNotExist) {
			return fmt.Errorf("remove out-of-retention raw event log backup: %w", err)
		}
	}
	return nil
}

func backupPath(path string, index int) string {
	return fmt.Sprintf("%s.%d", path, index)
}

// String returns a concise non-secret logger description for diagnostics.
func (l *RawEventLogger) String() string {
	return strings.TrimSpace(filepath.Clean(l.path))
}
