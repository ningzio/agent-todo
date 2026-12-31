//go:build pg

package postgres

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/ningzio/agent-todo/loom/internal/adapters/gitlocal"
)

func gitRun(t *testing.T, dir string, args ...string) string {
	t.Helper()
	cmd := exec.Command("git", append([]string{"-C", dir, "-c", "user.name=Fixture", "-c", "user.email=fixture@example.invalid"}, args...)...)
	b, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("git %v %v %s", args, err, b)
	}
	return strings.TrimSpace(string(b))
}

func gitCommit(t *testing.T, dir, file, data string) string {
	t.Helper()
	mustPG(t, os.WriteFile(filepath.Join(dir, file), []byte(data), 0o600))
	gitRun(t, dir, "add", ".")
	gitRun(t, dir, "commit", "-qm", "fixture")
	return gitRun(t, dir, "rev-parse", "HEAD")
}

type faultRef struct {
	gitlocal.Ref
	calls int
	fail  bool
}

func (w *faultRef) CAS(ctx context.Context, ref, old, next string) error {
	w.calls++
	if err := w.Ref.CAS(ctx, ref, old, next); err != nil {
		return err
	}
	if w.fail {
		return errors.New("lost response")
	}
	return nil
}

func TestRefRecovery(t *testing.T) {
	for _, mode := range []string{"before", "after", "drift", "limit", "race"} {
		t.Run(mode, func(t *testing.T) {
			f := scenario(t)
			f.claim(true)
			a, c := f.req.Actor, f.ctx
			dir := t.TempDir()
			gitRun(t, dir, "init", "-q", "-b", "fixture")
			base := gitCommit(t, dir, "a", "1")
			next := gitCommit(t, dir, "a", "2")
			ref := "refs/loom/child/" + string(f.req.AttemptID)
			w := &faultRef{Ref: gitlocal.Ref{Repo: dir, Allowed: ref}}
			mustPG(t, w.Ref.CAS(c, ref, gitlocal.Absent, base))
			x := GitIntent{fixtureID(t), fixtureID(t), f.req.LeaseID, 1, 1, "manifest", ref, base, next}
			switch mode {
			case "limit":
				for _, dst := range []string{"refs/heads/main", "refs/loom/delivery/x", "refs/loom/candidate/x", "refs/loom/child/other"} {
					if w.Ref.CAS(c, dst, gitlocal.Absent, next) == nil {
						t.Fatal(dst)
					}
				}
				if w.Ref.CAS(c, ref, gitlocal.Absent, next) == nil {
					t.Fatal("wrong old")
				}
				return
			case "race":
				ch := make(chan error, 2)
				for range 2 {
					go func() { ch <- w.Ref.CAS(c, ref, base, next) }()
				}
				one, two := <-ch, <-ch
				if (one == nil) == (two == nil) {
					t.Fatal("CAS")
				}
				return
			case "drift":
				third := gitCommit(t, dir, "extra", "3")
				mustPG(t, w.Ref.CAS(c, ref, base, third))
				if err := f.first.ApplyRef(c, a, x, w, true); err == nil || err.Error() != "drift" || w.calls != 0 {
					t.Fatal(err)
				}
				return
			case "after":
				w.fail = true
			}
			if f.first.ApplyRef(c, a, x, w, w.fail) == nil {
				t.Fatal("no interruption")
			}
			oldCalls := w.calls
			for i := range 4 {
				b, y := a, x
				switch i {
				case 0:
					b.RecoveryEpoch = "old"
				case 1:
					y.Fence++
				case 2:
					y.Round = fixtureID(t)
				case 3:
					y.Manifest = "other"
				}
				if f.second.ApplyRef(c, b, y, w, true) == nil || w.calls != oldCalls {
					t.Fatal("stale", i)
				}
			}
			w.fail = false
			mustPG(t, f.second.ApplyRef(c, a, x, w, true))
			mustPG(t, f.first.ApplyRef(c, a, x, w, true))
			if w.calls != 1 || f.number("SELECT count(*) FROM effects WHERE owner_id=$1 AND status='confirmed' AND observed_oid=expected_new_oid", a.OwnerID) != 1 {
				t.Fatal("duplicate")
			}
			t.Log(base, next, w.calls)
		})
	}
}
