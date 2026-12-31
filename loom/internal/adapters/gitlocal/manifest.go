package gitlocal

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"strings"

	"github.com/ningzio/agent-todo/loom/model"
)

type Change struct {
	Task, Result      model.ID
	Version           int64
	Base, Head, Input string
	Requires          []model.ID
	Reused            bool
	Revalidation      string
}
type Manifest struct {
	Round      model.ID
	Generation int64
	Base       string
	Items      []Change
}

func (m Manifest) Validate() error {
	if !oid.MatchString(m.Base) || m.Generation < 1 || m.Round == "" {
		return errors.New("invalid baseline")
	}
	seen := map[model.ID]bool{}
	tasks := map[model.ID]bool{}
	for _, item := range m.Items {
		if item.Task == "" || item.Result == "" || item.Version <= 0 || item.Input == "" || tasks[item.Task] || seen[item.Result] || !oid.MatchString(item.Head) || item.Base != m.Base || item.Reused && item.Revalidation == "" {
			return errors.New("invalid or unverified item")
		}
		for _, id := range item.Requires {
			if !seen[id] {
				return errors.New("dependency_invalidated")
			}
		}
		seen[item.Result] = true
		tasks[item.Task] = true
	}
	return nil
}

// Build supports linear child histories from the frozen round base. Work in
// a fresh detached tree so old candidates and sibling worktrees stay intact.
func (m Manifest) Build(ctx context.Context, repo string, step func(int, string, string) error) (string, error) {
	if err := m.Validate(); err != nil {
		return "", err
	}
	dir, err := os.MkdirTemp("", "loom-candidate-")
	if err != nil {
		return "", err
	}
	defer func() { _ = os.RemoveAll(dir) }()
	if err = exec.CommandContext(ctx, "git", "-C", repo, "worktree", "add", "--detach", dir, m.Base).Run(); err != nil {
		return "", err
	}
	defer func() { _ = exec.Command("git", "-C", repo, "worktree", "remove", "--force", dir).Run() }()
	tip := m.Base
	for i, item := range m.Items {
		if err = exec.CommandContext(ctx, "git", "-C", dir, "merge-base", "--is-ancestor", item.Base, item.Head).Run(); err != nil {
			return "", err
		}
		if err = exec.CommandContext(ctx, "git", "-C", dir, "-c", "user.name=Loom", "-c", "user.email=loom@example.invalid", "cherry-pick", item.Base+".."+item.Head).Run(); err != nil {
			return "", errors.New("integration conflict at " + string(item.Result))
		}
		b, e := exec.CommandContext(ctx, "git", "-C", dir, "rev-parse", "HEAD").Output()
		if e != nil {
			return "", e
		}
		next := strings.TrimSpace(string(b))
		if e = step(i, tip, next); e != nil {
			return "", e
		}
		tip = next
	}
	return tip, nil
}
