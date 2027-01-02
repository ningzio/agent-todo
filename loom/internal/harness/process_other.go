//go:build !unix

package harness

import (
	"context"
	"errors"
	"io"
	"os/exec"
	"time"
)

var errProcessGroupsUnsupported = errors.New("process-group management is only supported on Unix platforms")

// ProcessGroup is present on non-Unix builds so the package API remains stable.
type ProcessGroup struct{}

// StartProcessGroup reports that process-group management is unavailable.
func StartProcessGroup(context.Context, *exec.Cmd, *OutputFanout) (*ProcessGroup, error) {
	return nil, errProcessGroupsUnsupported
}

func (*ProcessGroup) PID() int               { return 0 }
func (*ProcessGroup) PGID() int              { return 0 }
func (*ProcessGroup) Stdin() io.WriteCloser  { return nil }
func (*ProcessGroup) Outputs() *OutputFanout { return nil }
func (*ProcessGroup) Done() <-chan struct{}  { return nil }
func (*ProcessGroup) Wait() error            { return errProcessGroupsUnsupported }
func (*ProcessGroup) Kill() error            { return errProcessGroupsUnsupported }
func (*ProcessGroup) Stop(context.Context, time.Duration) error {
	return errProcessGroupsUnsupported
}
