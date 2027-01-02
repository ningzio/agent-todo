package worktree

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"
)

type gitFixture struct {
	repoPath string
	baseSHA  string
}

func TestConcurrentBareRemoteFetchAndFourWorktrees(t *testing.T) {
	fixture := newGitFixture(t)
	root := t.TempDir()
	var mu sync.Mutex
	killed := make(map[int]string)
	groupPaths := make(map[int]string)
	var killOrderErr error
	manager, err := New(Config{
		WorktreeRoot: filepath.Join(root, "worktrees"),
		ScratchRoot:  filepath.Join(root, "scratch"),
		KillGroup: func(pgid int) error {
			mu.Lock()
			defer mu.Unlock()
			path := groupPaths[pgid]
			info, err := os.Stat(filepath.Join(path, "read-only.txt"))
			if err != nil || info.Mode().Perm() != 0o444 {
				killOrderErr = fmt.Errorf("PGID %d cleanup did not run before permission repair", pgid)
			}
			killed[pgid] = "killed"
			return nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	const count = 4
	handles := make([]*Handle, count)
	errorsByIndex := make([]error, count)
	var fetchErr error
	var group sync.WaitGroup
	group.Add(count + 1)
	go func() {
		defer group.Done()
		fetchErr = manager.Fetch(context.Background(), fixture.repoPath, "origin")
	}()
	for index := 0; index < count; index++ {
		index := index
		go func() {
			defer group.Done()
			handle, err := manager.Acquire(context.Background(), Request{
				RepoPath: fixture.repoPath, TaskID: fmt.Sprintf("task-%d", index), Stage: StageExecute,
				Branch: fmt.Sprintf("agent/task-%d", index), BaseRef: "refs/remotes/origin/loom",
				ExpectedBaseSHA: fixture.baseSHA,
			})
			handles[index], errorsByIndex[index] = handle, err
		}()
	}
	group.Wait()
	if fetchErr != nil {
		t.Fatalf("concurrent fetch failed: %v", fetchErr)
	}
	for index, err := range errorsByIndex {
		if err != nil {
			t.Fatalf("concurrent operation %d failed: %v", index, err)
		}
	}
	seen := make(map[string]struct{}, count)
	for index, handle := range handles {
		if handle == nil || handle.Mode() != ModeWorktree || handle.Branch() != fmt.Sprintf("agent/task-%d", index) {
			t.Fatalf("unexpected handle for task %d: %#v", index, handle)
		}
		if _, exists := seen[handle.Path()]; exists {
			t.Fatalf("duplicate worktree path %q", handle.Path())
		}
		seen[handle.Path()] = struct{}{}
		readOnly := filepath.Join(handle.Path(), "read-only.txt")
		if err := os.WriteFile(readOnly, []byte("clean me"), 0o600); err != nil {
			t.Fatal(err)
		}
		if err := os.Chmod(readOnly, 0o444); err != nil {
			t.Fatal(err)
		}
		if err := manager.SetProcessGroup(context.Background(), handle, 900+index); err != nil {
			t.Fatal(err)
		}
		mu.Lock()
		groupPaths[900+index] = handle.Path()
		mu.Unlock()
	}

	for _, handle := range handles {
		if err := manager.Cleanup(context.Background(), handle); err != nil {
			t.Fatalf("cleanup %q: %v", handle.Branch(), err)
		}
		if _, err := os.Stat(handle.Path()); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("worktree remains after cleanup: %s, err=%v", handle.Path(), err)
		}
	}
	mu.Lock()
	defer mu.Unlock()
	if len(killed) != count {
		t.Fatalf("expected %d process groups killed, got %d", count, len(killed))
	}
	if killOrderErr != nil {
		t.Fatal(killOrderErr)
	}
}

func TestBaselineMismatchDoesNotCreateBranch(t *testing.T) {
	fixture := newGitFixture(t)
	root := t.TempDir()
	manager, err := New(Config{WorktreeRoot: filepath.Join(root, "worktrees"), ScratchRoot: filepath.Join(root, "scratch")})
	if err != nil {
		t.Fatal(err)
	}
	_, err = manager.Acquire(context.Background(), Request{
		RepoPath: fixture.repoPath, TaskID: "baseline-check", Stage: StageExecute,
		Branch: "agent/baseline-check", BaseRef: "refs/remotes/origin/loom",
		ExpectedBaseSHA: strings.Repeat("0", len(fixture.baseSHA)),
	})
	if !errors.Is(err, ErrBaselineMismatch) {
		t.Fatalf("expected baseline mismatch, got %v", err)
	}
	if _, err := gitOutput(context.Background(), fixture.repoPath, "show-ref", "--verify", "refs/heads/agent/baseline-check"); err == nil {
		t.Fatal("branch was created despite a mismatched baseline")
	}
}

func TestHostLockBlocksWorktreeCreationUntilReleased(t *testing.T) {
	fixture := newGitFixture(t)
	root := t.TempDir()
	manager, err := New(Config{WorktreeRoot: filepath.Join(root, "worktrees"), ScratchRoot: filepath.Join(root, "scratch")})
	if err != nil {
		t.Fatal(err)
	}
	commonDir := strings.TrimSpace(runGit(t, fixture.repoPath, "rev-parse", "--git-common-dir"))
	if !filepath.IsAbs(commonDir) {
		commonDir = filepath.Join(fixture.repoPath, commonDir)
	}
	lockPath := filepath.Join(commonDir, "loom-worktree.lock")
	lock, err := os.OpenFile(lockPath, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	if err := syscall.Flock(int(lock.Fd()), syscall.LOCK_EX); err != nil {
		_ = lock.Close()
		t.Fatal(err)
	}
	defer func() {
		_ = syscall.Flock(int(lock.Fd()), syscall.LOCK_UN)
		_ = lock.Close()
	}()
	info, err := lock.Stat()
	if err != nil {
		t.Fatal(err)
	}
	if info.Mode().Perm() != 0o600 {
		t.Fatalf("repository lock mode = %o, want 600", info.Mode().Perm())
	}

	type acquisition struct {
		handle *Handle
		err    error
	}
	completed := make(chan acquisition, 1)
	go func() {
		handle, err := manager.Acquire(context.Background(), Request{
			RepoPath: fixture.repoPath, TaskID: "locked", Stage: StageExecute,
			Branch: "agent/locked", BaseRef: "refs/remotes/origin/loom", ExpectedBaseSHA: fixture.baseSHA,
		})
		completed <- acquisition{handle: handle, err: err}
	}()
	select {
	case result := <-completed:
		t.Fatalf("worktree acquisition ignored host lock: %v", result.err)
	case <-time.After(100 * time.Millisecond):
	}
	if err := syscall.Flock(int(lock.Fd()), syscall.LOCK_UN); err != nil {
		t.Fatal(err)
	}
	select {
	case result := <-completed:
		if result.err != nil {
			t.Fatal(result.err)
		}
		if err := manager.Cleanup(context.Background(), result.handle); err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("worktree acquisition did not resume after host lock was released")
	}
}

func TestProtectedBranchesAreRejected(t *testing.T) {
	for _, branch := range []string{"main", "master", "refs/heads/main", "agent/../main"} {
		t.Run(strings.ReplaceAll(branch, "/", "_"), func(t *testing.T) {
			if err := validateBranch(branch); !errors.Is(err, ErrProtectedBranch) {
				t.Fatalf("validateBranch(%q) = %v", branch, err)
			}
		})
	}
}

func TestScratchModeForNoRepoAndReadOnlyReview(t *testing.T) {
	fixture := newGitFixture(t)
	root := t.TempDir()
	manager, err := New(Config{WorktreeRoot: filepath.Join(root, "worktrees"), ScratchRoot: filepath.Join(root, "scratch")})
	if err != nil {
		t.Fatal(err)
	}
	before, err := gitOutput(context.Background(), fixture.repoPath, "worktree", "list", "--porcelain")
	if err != nil {
		t.Fatal(err)
	}
	requests := []Request{
		{TaskID: "no-repo", Stage: StageExecute},
		{RepoPath: fixture.repoPath, TaskID: "review", Stage: StageReview, Branch: "main"},
	}
	for _, request := range requests {
		handle, err := manager.Acquire(context.Background(), request)
		if err != nil {
			t.Fatal(err)
		}
		if handle.Mode() != ModeScratch {
			t.Fatalf("got mode %q for scratch request", handle.Mode())
		}
		if err := manager.Cleanup(context.Background(), handle); err != nil {
			t.Fatal(err)
		}
	}
	after, err := gitOutput(context.Background(), fixture.repoPath, "worktree", "list", "--porcelain")
	if err != nil {
		t.Fatal(err)
	}
	if before != after {
		t.Fatalf("scratch requests changed Git worktrees\nbefore:\n%s\nafter:\n%s", before, after)
	}
}

func TestStartupRecoveryKillsAndRemovesOrphanWorktree(t *testing.T) {
	fixture := newGitFixture(t)
	root := t.TempDir()
	var mu sync.Mutex
	var killed []int
	manager, err := New(Config{
		WorktreeRoot: filepath.Join(root, "worktrees"),
		ScratchRoot:  filepath.Join(root, "scratch"),
		KillGroup: func(pgid int) error {
			mu.Lock()
			defer mu.Unlock()
			killed = append(killed, pgid)
			return nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	handle, err := manager.Acquire(context.Background(), Request{
		RepoPath: fixture.repoPath, TaskID: "orphan", Stage: StageExecute,
		Branch: "agent/orphan", BaseRef: "refs/remotes/origin/loom", ExpectedBaseSHA: fixture.baseSHA,
	})
	if err != nil {
		t.Fatal(err)
	}
	readOnly := filepath.Join(handle.Path(), "read-only.txt")
	if err := os.WriteFile(readOnly, []byte("recover"), 0o444); err != nil {
		t.Fatal(err)
	}
	if err := manager.SetProcessGroup(context.Background(), handle, 4242); err != nil {
		t.Fatal(err)
	}

	recovered, err := manager.RecoverOrphans(context.Background(), fixture.repoPath, nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(recovered) != 1 || recovered[0] != handle.Path() {
		t.Fatalf("unexpected recovered paths: %#v", recovered)
	}
	if _, err := os.Stat(handle.Path()); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("orphan worktree remains, stat error %v", err)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(killed) != 1 || killed[0] != 4242 {
		t.Fatalf("expected PGID 4242 to be killed, got %#v", killed)
	}
}

func TestStartupRecoveryKeepsActiveBranch(t *testing.T) {
	fixture := newGitFixture(t)
	root := t.TempDir()
	manager, err := New(Config{WorktreeRoot: filepath.Join(root, "worktrees"), ScratchRoot: filepath.Join(root, "scratch")})
	if err != nil {
		t.Fatal(err)
	}
	handle, err := manager.Acquire(context.Background(), Request{
		RepoPath: fixture.repoPath, TaskID: "active", Stage: StageExecute,
		Branch: "agent/active", BaseRef: "refs/remotes/origin/loom", ExpectedBaseSHA: fixture.baseSHA,
	})
	if err != nil {
		t.Fatal(err)
	}
	recovered, err := manager.RecoverOrphans(context.Background(), fixture.repoPath, []string{handle.Branch()})
	if err != nil {
		t.Fatal(err)
	}
	if len(recovered) != 0 {
		t.Fatalf("active worktree was recovered: %#v", recovered)
	}
	if _, err := os.Stat(handle.Path()); err != nil {
		t.Fatalf("active worktree was removed: %v", err)
	}
	if err := manager.Cleanup(context.Background(), handle); err != nil {
		t.Fatal(err)
	}
}

func TestDefaultProcessGroupKillerStopsChildGroup(t *testing.T) {
	command := exec.Command("sh", "-c", "sleep 30")
	command.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	if err := command.Start(); err != nil {
		t.Fatal(err)
	}
	finished := make(chan error, 1)
	go func() { finished <- command.Wait() }()
	if err := killProcessGroup(command.Process.Pid); err != nil {
		t.Fatalf("kill process group: %v", err)
	}
	select {
	case err := <-finished:
		if err == nil {
			t.Fatal("process group exited without a signal")
		}
	case <-time.After(5 * time.Second):
		_ = command.Process.Kill()
		t.Fatal("process group did not stop")
	}
}

func TestDefaultProcessGroupKillerProtectsHostGroup(t *testing.T) {
	if err := killProcessGroup(syscall.Getpgrp()); !errors.Is(err, ErrProtectedProcessGroup) {
		t.Fatalf("host process group was not protected: %v", err)
	}
}

func newGitFixture(t *testing.T) gitFixture {
	t.Helper()
	root := t.TempDir()
	remote := filepath.Join(root, "remote.git")
	source := filepath.Join(root, "source")
	clone := filepath.Join(root, "clone")
	runGit(t, root, "init", "--bare", "--initial-branch=loom", remote)
	runGit(t, root, "init", "--initial-branch=loom", source)
	runGit(t, source, "config", "user.name", "Worktree Tests")
	runGit(t, source, "config", "user.email", "worktree-tests@example.invalid")
	if err := os.WriteFile(filepath.Join(source, "README.md"), []byte("pinned base\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	runGit(t, source, "add", "README.md")
	runGit(t, source, "commit", "-m", "seed base")
	runGit(t, source, "remote", "add", "origin", remote)
	runGit(t, source, "push", "origin", "refs/heads/loom:refs/heads/loom")
	runGit(t, root, "clone", "--branch", "loom", remote, clone)
	baseSHA := strings.TrimSpace(runGit(t, clone, "rev-parse", "HEAD"))
	return gitFixture{repoPath: clone, baseSHA: baseSHA}
}

func runGit(t *testing.T, directory string, args ...string) string {
	t.Helper()
	command := exec.Command("git", append([]string{"-C", directory}, args...)...)
	output, err := command.CombinedOutput()
	if err != nil {
		t.Fatalf("git %s: %v\n%s", strings.Join(args, " "), err, output)
	}
	return string(output)
}
