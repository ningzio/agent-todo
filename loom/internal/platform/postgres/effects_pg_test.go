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
	"github.com/ningzio/agent-todo/loom/model"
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
	calls     int
	fail      bool
	before    bool
	afterRead func()
}

func (w *faultRef) Read(ctx context.Context, ref string) (string, error) {
	if w.before {
		w.before = false
		return "", errors.New("read interrupted")
	}
	v, e := w.Ref.Read(ctx, ref)
	if e == nil && w.afterRead != nil {
		w.afterRead()
	}
	return v, e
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

			a, c := f.req.Actor, f.ctx
			dir := t.TempDir()
			gitRun(t, dir, "init", "-q", "-b", "fixture")
			base := gitCommit(t, dir, "a", "1")
			next := gitCommit(t, dir, "a", "2")
			f.code(dir, base)
			f.claim(true)
			ref := PrivateRef("child", a, a.TaskID, 1, f.req.AttemptID)
			w := &faultRef{Ref: gitlocal.Ref{Repo: dir, Allowed: ref}}
			mustPG(t, w.Ref.CAS(c, ref, gitlocal.Absent, base))
			x := GitIntent{fixtureID(t), a.TaskID, f.req.LeaseID, 1, 1, f.input(a.TaskID), ref, base, next, dir, 1}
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
				if err := f.first.ApplyRef(c, a, x, w); err == nil || err.Error() != "drift" || w.calls != 0 {
					t.Fatal(err)
				}
				return
			case "before":
				w.before = true
			case "after":
				w.fail = true
			}
			if f.first.ApplyRef(c, a, x, w) == nil {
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
				if f.second.ApplyRef(c, b, y, w) == nil || w.calls != oldCalls {
					t.Fatal("stale", i)
				}
			}
			w.fail = false
			mustPG(t, f.second.ApplyRef(c, a, x, w))
			mustPG(t, f.first.ApplyRef(c, a, x, w))
			if w.calls != 1 || f.number("SELECT count(*) FROM effects WHERE owner_id=$1 AND status='confirmed' AND observed_oid=expected_new_oid", a.OwnerID) != 1 {
				t.Fatal("duplicate")
			}
			t.Log(base, next, w.calls)
		})
	}
}

func (f *pgCase) code(repo, base string) {
	a := f.req.Actor
	f.exec("INSERT INTO task_policies VALUES($1,$2,$3,$4,$5,'verified-tree')", a.OwnerID, a.TaskID, scopesJSON(f.t, a.OuterScopes), repo, base)
}

func (f *pgCase) input(task model.ID) string {
	var d string
	mustPG(f.t, f.db.QueryRow("SELECT digest FROM inputs WHERE owner_id=$1 AND task_id=$2 ORDER BY generation DESC LIMIT 1", f.req.Actor.OwnerID, task).Scan(&d))
	return d
}
