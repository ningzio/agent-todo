//go:build unix

package harness

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"sync"
	"syscall"
	"time"
)

// ProcessGroup owns a subprocess started in an independent POSIX process group.
// Its stdout and stderr are always drained through bounded non-blocking fanout.
// StartProcessGroup closes the fanout after both child output streams end.
type ProcessGroup struct {
	command *exec.Cmd
	pgid    int
	stdin   *os.File
	outputs *OutputFanout
	done    chan struct{}

	waitMu  sync.Mutex
	waitErr error
	closeIn sync.Once
}

// StartProcessGroup starts command in a new process group. Subscribe to outputs
// before calling this method to observe startup output. The context governs the
// process lifetime and cancellation immediately kills the group. The command
// must not provide custom stdio or its own context cancellation callback.
func StartProcessGroup(ctx context.Context, command *exec.Cmd, outputs *OutputFanout) (*ProcessGroup, error) {
	if ctx == nil {
		return nil, errors.New("process context is required")
	}
	if command == nil || command.Path == "" {
		return nil, errors.New("a configured command is required")
	}
	if outputs == nil {
		return nil, errors.New("an output fanout is required")
	}
	if command.Stdin != nil || command.Stdout != nil || command.Stderr != nil {
		return nil, errors.New("process stdio is managed by ProcessGroup")
	}
	if command.Cancel != nil {
		return nil, errors.New("command context cancellation is incompatible with process-group cancellation")
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	stdinReader, stdinWriter, err := os.Pipe()
	if err != nil {
		return nil, fmt.Errorf("create child stdin: %w", err)
	}
	stdoutReader, stdoutWriter, err := os.Pipe()
	if err != nil {
		_ = stdinReader.Close()
		_ = stdinWriter.Close()
		return nil, fmt.Errorf("create child stdout: %w", err)
	}
	stderrReader, stderrWriter, err := os.Pipe()
	if err != nil {
		_ = stdinReader.Close()
		_ = stdinWriter.Close()
		_ = stdoutReader.Close()
		_ = stdoutWriter.Close()
		return nil, fmt.Errorf("create child stderr: %w", err)
	}

	command.Stdin = stdinReader
	command.Stdout = stdoutWriter
	command.Stderr = stderrWriter
	if command.SysProcAttr == nil {
		command.SysProcAttr = &syscall.SysProcAttr{}
	}
	command.SysProcAttr.Setpgid = true
	command.SysProcAttr.Pgid = 0
	if err := command.Start(); err != nil {
		closeFiles(stdinReader, stdinWriter, stdoutReader, stdoutWriter, stderrReader, stderrWriter)
		return nil, fmt.Errorf("start process group: %w", err)
	}

	_ = stdinReader.Close()
	_ = stdoutWriter.Close()
	_ = stderrWriter.Close()
	process := &ProcessGroup{
		command: command,
		pgid:    command.Process.Pid,
		stdin:   stdinWriter,
		outputs: outputs,
		done:    make(chan struct{}),
	}
	var pumps sync.WaitGroup
	pumps.Add(2)
	go func() {
		defer pumps.Done()
		_ = PumpOutput(stdoutReader, OutputStdout, outputs)
		_ = stdoutReader.Close()
	}()
	go func() {
		defer pumps.Done()
		_ = PumpOutput(stderrReader, OutputStderr, outputs)
		_ = stderrReader.Close()
	}()
	go func() {
		pumps.Wait()
		outputs.Close()
	}()
	go process.reap()
	go func() {
		select {
		case <-ctx.Done():
			_ = process.Kill()
		case <-process.done:
		}
	}()
	return process, nil
}

func (p *ProcessGroup) reap() {
	err := p.command.Wait()
	p.waitMu.Lock()
	p.waitErr = err
	p.waitMu.Unlock()
	p.closeIn.Do(func() { _ = p.stdin.Close() })
	close(p.done)
}

// PID returns the direct child process ID.
func (p *ProcessGroup) PID() int { return p.command.Process.Pid }

// PGID returns the independent process group ID, equal to the direct child PID.
func (p *ProcessGroup) PGID() int { return p.pgid }

// Stdin is the writable stream connected to the direct child.
func (p *ProcessGroup) Stdin() io.WriteCloser { return p.stdin }

// Outputs returns the fanout used to publish stdout and stderr chunks.
func (p *ProcessGroup) Outputs() *OutputFanout { return p.outputs }

// Done closes when the direct child has been waited and reaped.
func (p *ProcessGroup) Done() <-chan struct{} { return p.done }

// Wait returns the direct child's exit status. Calling it repeatedly is safe.
func (p *ProcessGroup) Wait() error {
	<-p.done
	p.waitMu.Lock()
	defer p.waitMu.Unlock()
	return p.waitErr
}

// Kill immediately sends SIGKILL to every process in the group. The reaper
// goroutine then waits for the direct child so it cannot remain a zombie.
func (p *ProcessGroup) Kill() error { return p.signalGroup(syscall.SIGKILL) }

// Stop sends SIGTERM to the entire group, escalates to SIGKILL after grace, and
// waits until the group is gone and the direct child has been reaped.
func (p *ProcessGroup) Stop(ctx context.Context, grace time.Duration) error {
	if ctx == nil {
		return errors.New("stop context is required")
	}
	if grace < 0 {
		return errors.New("grace period cannot be negative")
	}
	if err := p.signalGroup(syscall.SIGTERM); err != nil {
		return err
	}
	deadline := time.NewTimer(grace)
	defer deadline.Stop()
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()

	for p.groupExists() {
		select {
		case <-ctx.Done():
			_ = p.Kill()
			p.waitForGroupExit()
			<-p.done
			return ctx.Err()
		case <-deadline.C:
			_ = p.Kill()
			p.waitForGroupExit()
			<-p.done
			return nil
		case <-ticker.C:
		}
	}
	<-p.done
	return nil
}

func (p *ProcessGroup) signalGroup(signal syscall.Signal) error {
	if err := syscall.Kill(-p.pgid, signal); err != nil && !errors.Is(err, syscall.ESRCH) {
		return fmt.Errorf("signal process group %d: %w", p.pgid, err)
	}
	return nil
}

func (p *ProcessGroup) groupExists() bool {
	err := syscall.Kill(-p.pgid, 0)
	return err == nil || errors.Is(err, syscall.EPERM)
}

func (p *ProcessGroup) waitForGroupExit() {
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	for p.groupExists() {
		<-ticker.C
	}
}

func closeFiles(files ...*os.File) {
	for _, file := range files {
		if file != nil {
			_ = file.Close()
		}
	}
}
