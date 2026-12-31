// Package gitlocal is the isolated single-host Git adapter for P0.
package gitlocal

import (
	"context"
	"errors"
	"os/exec"
	"regexp"
	"strings"
)

const Absent = "0000000000000000000000000000000000000000"

var (
	oid     = regexp.MustCompile("^[0-9a-f]{40}$")
	private = regexp.MustCompile("^refs/loom/(child|candidate|delivery)/[a-z0-9-]+(/[a-z0-9-]+)*$")
)

// Ref is constructed by the trusted host for exactly one approved destination.
type Ref struct{ Repo, Allowed string }

func (r Ref) Read(ctx context.Context, ref string) (string, error) {
	if !private.MatchString(ref) || ref != r.Allowed {
		return "", errors.New("ref not authorized")
	}
	b, err := exec.CommandContext(ctx, "git", "-C", r.Repo, "rev-parse", "--verify", "--quiet", ref).Output()
	if err != nil {
		var exit *exec.ExitError
		if errors.As(err, &exit) && exit.ExitCode() == 1 {
			return Absent, nil
		}
		return "", err
	}
	return strings.TrimSpace(string(b)), nil
}

func (r Ref) CAS(ctx context.Context, ref, old, next string) error {
	if ref != r.Allowed || !private.MatchString(ref) || !oid.MatchString(old) || !oid.MatchString(next) || next == Absent || old == next || strings.HasPrefix(ref, "refs/loom/delivery/") && old != Absent {
		return errors.New("invalid ref update")
	}
	if old != Absent {
		if err := exec.CommandContext(ctx, "git", "-C", r.Repo, "merge-base", "--is-ancestor", old, next).Run(); err != nil {
			return err
		}
	}
	return exec.CommandContext(ctx, "git", "-C", r.Repo, "update-ref", "--no-deref", ref, next, old).Run()
}

// AcceptAt checks the actual clean worktree before invoking acceptance.
func AcceptAt(ctx context.Context, repo, expected string, accept func() error) error {
	head, e := exec.CommandContext(ctx, "git", "-C", repo, "rev-parse", "HEAD").Output()
	if e != nil || !oid.MatchString(expected) || strings.TrimSpace(string(head)) != expected {
		return errors.New("checkout mismatch")
	}
	status, e := exec.CommandContext(ctx, "git", "-C", repo, "status", "--porcelain").Output()
	if e != nil || len(status) != 0 {
		return errors.New("unclean worktree")
	}
	return accept()
}

// Repository is the host's canonical checkout identity for this local adapter.
func (r Ref) Repository() string { return r.Repo }
