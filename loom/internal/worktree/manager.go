// Package worktree manages isolated Git worktrees and non-repository scratch
// directories for Loom attempts.
package worktree

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strings"
	"syscall"
	"time"
)

var (
	// ErrBaselineMismatch means the named baseline did not resolve to the pinned
	// commit supplied by the caller.
	ErrBaselineMismatch = errors.New("worktree baseline does not match pinned commit")
	// ErrProtectedBranch means an attempt tried to create a non-attempt branch.
	ErrProtectedBranch = errors.New("worktree branch must be an isolated agent branch")
	// ErrInvalidHandle means a handle was not created by a Manager or was already
	// cleaned up.
	ErrInvalidHandle = errors.New("invalid or closed worktree handle")
	// ErrProtectedProcessGroup means cleanup was asked to kill the daemon's own
	// process group.
	ErrProtectedProcessGroup = errors.New("refuse to kill the host process group")
)

// Mode identifies whether an attempt uses a Git worktree or an isolated
// scratch directory.
type Mode string

const (
	ModeWorktree Mode = "worktree"
	ModeScratch  Mode = "scratch"
)

// Stage describes the access mode requested by an attempt.
type Stage string

const (
	StageExecute  Stage = "execute"
	StageReview   Stage = "review"
	StageResearch Stage = "research"
)

// Config selects isolated roots and the process-group killer used during
// cleanup. WorktreeRoot and ScratchRoot are created with owner-only access.
type Config struct {
	WorktreeRoot string
	ScratchRoot  string
	KillGroup    func(pgid int) error
}

// Request contains the pinned baseline and desired per-attempt branch.
type Request struct {
	RepoPath        string
	TaskID          string
	Stage           Stage
	ReadOnly        bool
	Branch          string
	BaseRef         string
	ExpectedBaseSHA string
}

// Handle is an opaque lease on an isolated worktree or scratch directory.
type Handle struct {
	path      string
	repoPath  string
	branch    string
	taskID    string
	mode      Mode
	baseSHA   string
	statePath string
	pgid      int
	closed    bool
	createdAt time.Time
}

// Path returns the working directory path.
func (handle *Handle) Path() string {
	if handle == nil {
		return ""
	}
	return handle.path
}

// Mode returns the isolation mode of the handle.
func (handle *Handle) Mode() Mode {
	if handle == nil {
		return ""
	}
	return handle.mode
}

// Branch returns the attempt branch for a worktree handle.
func (handle *Handle) Branch() string {
	if handle == nil {
		return ""
	}
	return handle.branch
}

// TaskID returns the task identity attached to the handle.
func (handle *Handle) TaskID() string {
	if handle == nil {
		return ""
	}
	return handle.taskID
}

// Manager serializes Git mutations by the repository's common Git directory.
type Manager struct {
	worktreeRoot string
	scratchRoot  string
	killGroup    func(int) error
}

// New creates an isolated worktree manager.
func New(config Config) (*Manager, error) {
	if strings.TrimSpace(config.WorktreeRoot) == "" || strings.TrimSpace(config.ScratchRoot) == "" {
		return nil, errors.New("worktree and scratch roots are required")
	}
	worktreeRoot, err := filepath.Abs(config.WorktreeRoot)
	if err != nil {
		return nil, fmt.Errorf("resolve worktree root: %w", err)
	}
	scratchRoot, err := filepath.Abs(config.ScratchRoot)
	if err != nil {
		return nil, fmt.Errorf("resolve scratch root: %w", err)
	}
	if err := ensureDirectory(worktreeRoot); err != nil {
		return nil, fmt.Errorf("prepare worktree root: %w", err)
	}
	if err := ensureDirectory(scratchRoot); err != nil {
		return nil, fmt.Errorf("prepare scratch root: %w", err)
	}
	killGroup := config.KillGroup
	if killGroup == nil {
		killGroup = killProcessGroup
	}
	return &Manager{worktreeRoot: worktreeRoot, scratchRoot: scratchRoot, killGroup: killGroup}, nil
}

// Acquire returns a new isolated worktree for a writable repository stage, or
// an isolated scratch directory for a no-repository or read-only stage.
func (manager *Manager) Acquire(ctx context.Context, request Request) (*Handle, error) {
	if manager == nil || strings.TrimSpace(request.TaskID) == "" {
		return nil, errors.New("manager and task identity are required")
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if request.RepoPath == "" || request.ReadOnly || request.Stage == StageReview || request.Stage == StageResearch {
		return manager.acquireScratch(request)
	}
	if request.Stage != "" && request.Stage != StageExecute {
		return nil, fmt.Errorf("unsupported writable stage %q", request.Stage)
	}
	if err := validateBranch(request.Branch); err != nil {
		return nil, err
	}
	if !validCommitSHA(request.ExpectedBaseSHA) {
		return nil, ErrBaselineMismatch
	}

	repoPath, err := filepath.Abs(request.RepoPath)
	if err != nil {
		return nil, fmt.Errorf("resolve repository path: %w", err)
	}
	if info, err := os.Stat(repoPath); err != nil || !info.IsDir() {
		return nil, fmt.Errorf("repository path is not a directory: %s", repoPath)
	}

	var handle *Handle
	err = manager.withRepoLock(ctx, repoPath, func(commonDir string) error {
		baseRef := request.BaseRef
		if baseRef == "" {
			baseRef = "HEAD"
		}
		if strings.IndexByte(baseRef, 0) >= 0 || strings.HasPrefix(baseRef, "-") {
			return ErrBaselineMismatch
		}
		resolved, err := gitOutput(ctx, repoPath, "rev-parse", "--verify", "--quiet", "--end-of-options", baseRef+"^{commit}")
		if err != nil || strings.TrimSpace(resolved) != request.ExpectedBaseSHA {
			return ErrBaselineMismatch
		}
		if _, err := gitOutput(ctx, repoPath, "check-ref-format", "--branch", request.Branch); err != nil {
			return fmt.Errorf("invalid attempt branch: %w", err)
		}

		path, err := os.MkdirTemp(manager.worktreeRoot, safeComponent(request.TaskID)+"-")
		if err != nil {
			return fmt.Errorf("reserve worktree path: %w", err)
		}
		if err := os.Remove(path); err != nil {
			return fmt.Errorf("prepare worktree destination: %w", err)
		}
		if _, err := gitOutput(ctx, repoPath, "worktree", "add", "--no-track", "-b", request.Branch, path, request.ExpectedBaseSHA); err != nil {
			return fmt.Errorf("create attempt worktree: %w", err)
		}

		handle = &Handle{
			path: path, repoPath: repoPath, branch: request.Branch, taskID: request.TaskID,
			mode: ModeWorktree, baseSHA: request.ExpectedBaseSHA,
			createdAt: time.Now().UTC(),
		}
		if err := manager.writeState(handle, commonDir); err != nil {
			_ = manager.removeWorktreeLocked(context.Background(), handle)
			return fmt.Errorf("record attempt worktree: %w", err)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return handle, nil
}

func (manager *Manager) acquireScratch(request Request) (*Handle, error) {
	path, err := os.MkdirTemp(manager.scratchRoot, safeComponent(request.TaskID)+"-")
	if err != nil {
		return nil, fmt.Errorf("create isolated scratch directory: %w", err)
	}
	return &Handle{path: path, taskID: request.TaskID, mode: ModeScratch, createdAt: time.Now().UTC()}, nil
}

// Fetch runs git fetch under the same host lock used for worktree creation and
// cleanup, so concurrent attempts do not race shared Git metadata updates.
func (manager *Manager) Fetch(ctx context.Context, repoPath, remote string) error {
	if strings.TrimSpace(remote) == "" || strings.IndexByte(remote, 0) >= 0 {
		return errors.New("git remote is required")
	}
	repoPath, err := filepath.Abs(repoPath)
	if err != nil {
		return fmt.Errorf("resolve repository path: %w", err)
	}
	return manager.withRepoLock(ctx, repoPath, func(string) error {
		if _, err := gitOutput(ctx, repoPath, "fetch", "--prune", "--", remote); err != nil {
			return fmt.Errorf("fetch Git remote: %w", err)
		}
		return nil
	})
}

// SetProcessGroup persists the attempt PGID so startup recovery can terminate
// an orphaned process group before removing its worktree.
func (manager *Manager) SetProcessGroup(ctx context.Context, handle *Handle, pgid int) error {
	if manager == nil || handle == nil || handle.closed || pgid <= 0 {
		return ErrInvalidHandle
	}
	if pgid == syscall.Getpgrp() {
		return ErrProtectedProcessGroup
	}
	if handle.mode == ModeScratch {
		handle.pgid = pgid
		return nil
	}
	return manager.withRepoLock(ctx, handle.repoPath, func(commonDir string) error {
		previous := handle.pgid
		handle.pgid = pgid
		if err := manager.writeState(handle, commonDir); err != nil {
			handle.pgid = previous
			return err
		}
		return nil
	})
}

// Cleanup terminates the recorded process group, restores owner write access
// without following symlinks, then removes the worktree and prunes Git metadata.
func (manager *Manager) Cleanup(ctx context.Context, handle *Handle) error {
	if manager == nil || handle == nil || handle.closed || handle.path == "" {
		return ErrInvalidHandle
	}
	if handle.mode == ModeWorktree && !withinRoot(manager.worktreeRoot, handle.path) ||
		handle.mode == ModeScratch && !withinRoot(manager.scratchRoot, handle.path) {
		return ErrInvalidHandle
	}
	if err := manager.killGroup(handle.pgid); err != nil {
		return fmt.Errorf("kill attempt process group: %w", err)
	}
	if err := makeTreeWritable(handle.path); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return fmt.Errorf("restore worktree permissions: %w", err)
	}
	if handle.mode == ModeScratch {
		if err := os.RemoveAll(handle.path); err != nil {
			return fmt.Errorf("remove scratch directory: %w", err)
		}
		handle.closed = true
		return nil
	}
	if handle.mode != ModeWorktree {
		return ErrInvalidHandle
	}
	if err := manager.withRepoLock(ctx, handle.repoPath, func(string) error {
		return manager.removeWorktreeLocked(ctx, handle)
	}); err != nil {
		return err
	}
	handle.closed = true
	return nil
}

// RecoverOrphans removes manager-owned worktrees under WorktreeRoot that are
// not listed as active. It also terminates any persisted process group first.
func (manager *Manager) RecoverOrphans(ctx context.Context, repoPath string, activeBranches []string) ([]string, error) {
	if manager == nil {
		return nil, errors.New("worktree manager is required")
	}
	repoPath, err := filepath.Abs(repoPath)
	if err != nil {
		return nil, fmt.Errorf("resolve repository path: %w", err)
	}
	active := make(map[string]struct{}, len(activeBranches))
	for _, branch := range activeBranches {
		active[branch] = struct{}{}
	}
	var recovered []string
	err = manager.withRepoLock(ctx, repoPath, func(commonDir string) error {
		stateByPath, err := manager.readStates(commonDir)
		if err != nil {
			return err
		}
		entries, err := listWorktrees(ctx, repoPath)
		if err != nil {
			return err
		}
		for _, entry := range entries {
			if !withinRoot(manager.worktreeRoot, entry.path) || entry.branch == "" {
				continue
			}
			if _, ok := active[entry.branch]; ok {
				continue
			}
			if !strings.HasPrefix(entry.branch, "agent/") {
				continue
			}
			state, found := stateByPath[entry.path]
			handle := &Handle{path: entry.path, repoPath: repoPath, branch: entry.branch, mode: ModeWorktree}
			if found {
				if state.RepoPath != repoPath || state.Branch != entry.branch || !withinRoot(manager.worktreeRoot, state.Path) {
					return fmt.Errorf("orphan state does not match registered worktree %q", entry.path)
				}
				handle.taskID, handle.baseSHA, handle.pgid, handle.statePath = state.TaskID, state.BaseSHA, state.PGID, state.pathFile
			}
			if err := manager.killGroup(handle.pgid); err != nil {
				return fmt.Errorf("kill orphan process group for %q: %w", entry.path, err)
			}
			if err := makeTreeWritable(entry.path); err != nil && !errors.Is(err, fs.ErrNotExist) {
				return fmt.Errorf("restore orphan worktree permissions %q: %w", entry.path, err)
			}
			if err := manager.removeWorktreeLocked(ctx, handle); err != nil {
				return err
			}
			recovered = append(recovered, entry.path)
		}
		if _, err := gitOutput(ctx, repoPath, "worktree", "prune", "--expire", "now"); err != nil {
			return fmt.Errorf("prune orphan worktree metadata: %w", err)
		}
		return nil
	})
	if err != nil {
		return recovered, err
	}
	sort.Strings(recovered)
	return recovered, nil
}

type worktreeEntry struct {
	path   string
	branch string
}

type persistedState struct {
	RepoPath  string    `json:"repo_path"`
	Path      string    `json:"worktree_path"`
	Branch    string    `json:"branch"`
	TaskID    string    `json:"task_id"`
	BaseSHA   string    `json:"base_sha"`
	PGID      int       `json:"pgid"`
	CreatedAt time.Time `json:"created_at"`
}

func (manager *Manager) writeState(handle *Handle, commonDir string) error {
	stateDir := filepath.Join(commonDir, "loom-attempts")
	if err := ensureDirectory(stateDir); err != nil {
		return err
	}
	state := persistedState{
		RepoPath: handle.repoPath, Path: handle.path, Branch: handle.branch, TaskID: handle.taskID,
		BaseSHA: handle.baseSHA, PGID: handle.pgid, CreatedAt: handle.createdAt,
	}
	encoded, err := json.Marshal(state)
	if err != nil {
		return err
	}
	temporary, err := os.CreateTemp(stateDir, ".attempt-*.tmp")
	if err != nil {
		return err
	}
	temporaryPath := temporary.Name()
	defer func() { _ = os.Remove(temporaryPath) }()
	if err := temporary.Chmod(0o600); err != nil {
		_ = temporary.Close()
		return err
	}
	if _, err := temporary.Write(encoded); err != nil {
		_ = temporary.Close()
		return err
	}
	if err := temporary.Sync(); err != nil {
		_ = temporary.Close()
		return err
	}
	if err := temporary.Close(); err != nil {
		return err
	}
	path := manager.statePath(commonDir, handle.branch)
	if err := os.Rename(temporaryPath, path); err != nil {
		return err
	}
	handle.statePath = path
	return nil
}

func (manager *Manager) statePath(commonDir, branch string) string {
	digest := sha256.Sum256([]byte(branch))
	return filepath.Join(commonDir, "loom-attempts", hex.EncodeToString(digest[:])+".json")
}

type storedState struct {
	persistedState
	pathFile string
}

func (manager *Manager) readStates(commonDir string) (map[string]storedState, error) {
	states := make(map[string]storedState)
	stateDir := filepath.Join(commonDir, "loom-attempts")
	info, err := os.Lstat(stateDir)
	if errors.Is(err, os.ErrNotExist) {
		return states, nil
	}
	if err != nil {
		return nil, err
	}
	if !info.IsDir() || info.Mode()&os.ModeSymlink != 0 {
		return nil, errors.New("persisted worktree state path is not a real directory")
	}
	entries, err := os.ReadDir(stateDir)
	if err != nil {
		return nil, err
	}
	for _, entry := range entries {
		if !strings.HasSuffix(entry.Name(), ".json") {
			continue
		}
		path := filepath.Join(stateDir, entry.Name())
		fileInfo, err := os.Lstat(path)
		if err != nil {
			return nil, err
		}
		if !fileInfo.Mode().IsRegular() {
			return nil, errors.New("persisted worktree state is not a regular file")
		}
		data, err := os.ReadFile(path)
		if err != nil {
			return nil, fmt.Errorf("read worktree state: %w", err)
		}
		var state persistedState
		if err := json.Unmarshal(data, &state); err != nil {
			return nil, fmt.Errorf("decode worktree state: %w", err)
		}
		if state.Path == "" || state.Branch == "" || state.RepoPath == "" || state.PGID < 0 {
			return nil, errors.New("invalid persisted worktree state")
		}
		states[filepath.Clean(state.Path)] = storedState{persistedState: state, pathFile: path}
	}
	return states, nil
}

func (manager *Manager) removeWorktreeLocked(ctx context.Context, handle *Handle) error {
	if _, err := gitOutput(ctx, handle.repoPath, "worktree", "remove", "--force", handle.path); err != nil {
		return fmt.Errorf("remove Git worktree: %w", err)
	}
	if _, err := gitOutput(ctx, handle.repoPath, "worktree", "prune", "--expire", "now"); err != nil {
		return fmt.Errorf("prune Git worktrees: %w", err)
	}
	if handle.statePath != "" {
		if err := os.Remove(handle.statePath); err != nil && !errors.Is(err, os.ErrNotExist) {
			return fmt.Errorf("remove worktree state: %w", err)
		}
	}
	return nil
}

func listWorktrees(ctx context.Context, repoPath string) ([]worktreeEntry, error) {
	output, err := gitOutput(ctx, repoPath, "worktree", "list", "--porcelain")
	if err != nil {
		return nil, err
	}
	var entries []worktreeEntry
	var current worktreeEntry
	flush := func() {
		if current.path != "" {
			current.path = filepath.Clean(current.path)
			entries = append(entries, current)
		}
		current = worktreeEntry{}
	}
	for _, line := range strings.Split(output, "\n") {
		switch {
		case line == "":
			flush()
		case strings.HasPrefix(line, "worktree "):
			current.path = strings.TrimPrefix(line, "worktree ")
		case strings.HasPrefix(line, "branch "):
			current.branch = strings.TrimPrefix(line, "branch refs/heads/")
		}
	}
	flush()
	return entries, nil
}

func (manager *Manager) withRepoLock(ctx context.Context, repoPath string, operation func(commonDir string) error) error {
	commonOutput, err := gitOutput(ctx, repoPath, "rev-parse", "--git-common-dir")
	if err != nil {
		return fmt.Errorf("resolve common Git directory: %w", err)
	}
	commonDir := strings.TrimSpace(commonOutput)
	if !filepath.IsAbs(commonDir) {
		commonDir = filepath.Join(repoPath, commonDir)
	}
	commonDir, err = filepath.Abs(commonDir)
	if err != nil {
		return fmt.Errorf("resolve common Git directory: %w", err)
	}
	lockPath := filepath.Join(commonDir, "loom-worktree.lock")
	fd, err := syscall.Open(lockPath, syscall.O_CREAT|syscall.O_RDWR|syscall.O_CLOEXEC|syscall.O_NOFOLLOW, 0o600)
	if err != nil {
		return fmt.Errorf("open repository lock: %w", err)
	}
	lock := os.NewFile(uintptr(fd), lockPath)
	defer func() { _ = lock.Close() }()
	info, err := lock.Stat()
	if err != nil || !info.Mode().IsRegular() {
		return errors.New("repository lock is not a regular file")
	}
	if err := lock.Chmod(0o600); err != nil {
		return fmt.Errorf("secure repository lock: %w", err)
	}
	for {
		if err := syscall.Flock(fd, syscall.LOCK_EX|syscall.LOCK_NB); err == nil {
			break
		} else if !errors.Is(err, syscall.EWOULDBLOCK) && !errors.Is(err, syscall.EAGAIN) && !errors.Is(err, syscall.EINTR) {
			return fmt.Errorf("lock repository Git metadata: %w", err)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(20 * time.Millisecond):
		}
	}
	defer func() { _ = syscall.Flock(fd, syscall.LOCK_UN) }()
	if err := ctx.Err(); err != nil {
		return err
	}
	return operation(commonDir)
}

func gitOutput(ctx context.Context, repoPath string, args ...string) (string, error) {
	commandArgs := append([]string{"-C", repoPath}, args...)
	command := exec.CommandContext(ctx, "git", commandArgs...)
	output, err := command.CombinedOutput()
	if err != nil {
		return "", fmt.Errorf("git %s: %w: %s", strings.Join(args, " "), err, strings.TrimSpace(string(output)))
	}
	return strings.TrimSpace(string(output)), nil
}

func validateBranch(branch string) error {
	if branch == "main" || branch == "master" || !strings.HasPrefix(branch, "agent/") || strings.Contains(branch, "..") || strings.ContainsAny(branch, "\x00\n\r") {
		return ErrProtectedBranch
	}
	return nil
}

func validCommitSHA(value string) bool {
	if len(value) != 40 && len(value) != 64 {
		return false
	}
	_, err := hex.DecodeString(value)
	return err == nil && strings.ToLower(value) == value
}

func ensureDirectory(path string) error {
	if err := os.MkdirAll(path, 0o700); err != nil {
		return err
	}
	info, err := os.Lstat(path)
	if err != nil {
		return err
	}
	if !info.IsDir() || info.Mode()&os.ModeSymlink != 0 {
		return errors.New("managed root must be a real directory")
	}
	return os.Chmod(path, 0o700)
}

func safeComponent(value string) string {
	var builder strings.Builder
	for _, character := range value {
		if character >= 'a' && character <= 'z' || character >= 'A' && character <= 'Z' || character >= '0' && character <= '9' || character == '-' || character == '_' {
			builder.WriteRune(character)
		} else {
			builder.WriteByte('_')
		}
		if builder.Len() >= 80 {
			break
		}
	}
	if builder.Len() == 0 {
		return "attempt"
	}
	return builder.String()
}

func withinRoot(root, candidate string) bool {
	root, err := filepath.Abs(root)
	if err != nil {
		return false
	}
	candidate, err = filepath.Abs(candidate)
	if err != nil {
		return false
	}
	relative, err := filepath.Rel(root, candidate)
	return err == nil && relative != "." && relative != ".." && !strings.HasPrefix(relative, ".."+string(filepath.Separator))
}

func makeTreeWritable(root string) error {
	return makePathWritable(root, true)
}

func makePathWritable(root string, top bool) error {
	info, err := os.Lstat(root)
	if err != nil {
		return err
	}
	if info.Mode()&os.ModeSymlink != 0 {
		if top {
			return errors.New("refuse to change permissions through a symlink")
		}
		return nil
	}
	if info.IsDir() {
		if err := os.Chmod(root, info.Mode().Perm()|0o700); err != nil {
			return err
		}
		entries, err := os.ReadDir(root)
		if err != nil {
			return err
		}
		for _, entry := range entries {
			if err := makePathWritable(filepath.Join(root, entry.Name()), false); err != nil && !errors.Is(err, fs.ErrNotExist) {
				return err
			}
		}
		return nil
	}
	if info.Mode().IsRegular() {
		return os.Chmod(root, info.Mode().Perm()|0o200)
	}
	return nil
}

func killProcessGroup(pgid int) error {
	if pgid <= 0 {
		return nil
	}
	if pgid == syscall.Getpgrp() {
		return ErrProtectedProcessGroup
	}
	if err := syscall.Kill(-pgid, syscall.SIGKILL); err != nil && !errors.Is(err, syscall.ESRCH) {
		return err
	}
	return nil
}
