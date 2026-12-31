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

// DataResult is an accepted report, never a Git step. Its own upstream
// dependencies still impose ordering on consumers of the report.
type DataResult struct {
	Task, Result model.ID
	Version      int64
	Input        string
	Requires     []model.ID
}

type Manifest struct {
	Data       []DataResult `json:",omitempty"`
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
	data := map[model.ID][]model.ID{}
	for _, d := range m.Data {
		_, duplicate := data[d.Result]
		if d.Task == "" || d.Result == "" || d.Version < 1 || d.Input == "" || tasks[d.Task] || duplicate {
			return errors.New("invalid data result")
		}
		tasks[d.Task] = true
		data[d.Result] = d.Requires
	}
	// Resolve only reports whose complete dependency chain is already available.
	// Removing a report before visiting its inputs also rejects cycles.
	var ready func(model.ID) bool
	ready = func(id model.ID) bool {
		if seen[id] {
			return true
		}
		deps, ok := data[id]
		if !ok {
			return false
		}
		delete(data, id)
		for _, up := range deps {
			if !ready(up) {
				return false
			}
		}
		seen[id] = true
		return true
	}
	for _, item := range m.Items {
		_, report := data[item.Result]
		if item.Task == "" || item.Result == "" || item.Version <= 0 || item.Input == "" || tasks[item.Task] || seen[item.Result] || report || !oid.MatchString(item.Head) || item.Base != m.Base || item.Reused && item.Revalidation == "" {
			return errors.New("invalid or unverified item")
		}
		for _, id := range item.Requires {
			if !ready(id) {
				return errors.New("dependency_invalidated")
			}
		}
		seen[item.Result] = true
		tasks[item.Task] = true
	}
	for id := range data {
		if !ready(id) {
			return errors.New("dependency_invalidated")
		}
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
