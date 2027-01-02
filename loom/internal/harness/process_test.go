//go:build unix

package harness

import (
	"bufio"
	"context"
	"errors"
	"os/exec"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"
)

func TestProcessGroupKillsDescendantsAndReapsLeader(t *testing.T) {
	process, childPID := startProcessWithChild(t, context.Background())
	if process.PGID() != process.PID() {
		t.Fatalf("process group id = %d, pid = %d", process.PGID(), process.PID())
	}
	if process.PGID() == syscall.Getpgrp() {
		t.Fatal("child was not placed in an independent process group")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := process.Stop(ctx, 30*time.Millisecond); err != nil {
		t.Fatalf("Stop() error = %v", err)
	}
	select {
	case <-process.Done():
	default:
		t.Fatal("direct child was not reaped")
	}
	assertProcessEventuallyGone(t, process.PID())
	assertProcessEventuallyGone(t, childPID)
}

func TestProcessGroupContextCancellationImmediatelyKillsTree(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	process, childPID := startProcessWithChild(t, ctx)
	cancel()
	select {
	case <-process.Done():
	case <-time.After(3 * time.Second):
		t.Fatal("context cancellation did not kill and reap the process group")
	}
	assertProcessEventuallyGone(t, process.PID())
	assertProcessEventuallyGone(t, childPID)
}

func TestSlowOutputConsumerCannotBlockChildProcess(t *testing.T) {
	fanout := NewOutputFanout()
	stdoutSubscription, err := fanout.Subscribe(OutputStdout, 1)
	if err != nil {
		t.Fatalf("Subscribe() error = %v", err)
	}
	stderrSubscription, err := fanout.Subscribe(OutputStderr, 1)
	if err != nil {
		t.Fatalf("Subscribe() error = %v", err)
	}
	command := exec.Command("/bin/sh", "-c", "head -c 4194304 /dev/zero; head -c 4194304 /dev/zero >&2")
	process, err := StartProcessGroup(context.Background(), command, fanout)
	if err != nil {
		t.Fatalf("StartProcessGroup() error = %v", err)
	}
	select {
	case err := <-waitProcess(process):
		if err != nil {
			t.Fatalf("child exited with error while output consumer was slow: %v", err)
		}
	case <-time.After(5 * time.Second):
		_ = process.Kill()
		t.Fatal("slow output consumer backpressured the child process")
	}
	for range stdoutSubscription.C {
	}
	for range stderrSubscription.C {
	}
}

func startProcessWithChild(t *testing.T, ctx context.Context) (*ProcessGroup, int) {
	t.Helper()
	fanout := NewOutputFanout()
	subscription, err := fanout.Subscribe(OutputStdout, 8)
	if err != nil {
		t.Fatalf("Subscribe() error = %v", err)
	}
	command := exec.Command("/bin/sh", "-c", "sleep 60 & echo $!; wait")
	process, err := StartProcessGroup(ctx, command, fanout)
	if err != nil {
		t.Fatalf("StartProcessGroup() error = %v", err)
	}
	line, err := bufio.NewReader(subscription.Reader()).ReadString('\n')
	if err != nil {
		_ = process.Kill()
		t.Fatalf("read descendant pid: %v", err)
	}
	childPID, err := strconv.Atoi(strings.TrimSpace(line))
	if err != nil || childPID < 1 {
		_ = process.Kill()
		t.Fatalf("invalid descendant pid %q (error %v)", line, err)
	}
	return process, childPID
}

func assertProcessEventuallyGone(t *testing.T, pid int) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		err := syscall.Kill(pid, 0)
		if errors.Is(err, syscall.ESRCH) {
			return
		}
		if err != nil && !errors.Is(err, syscall.EPERM) {
			t.Fatalf("check process %d: %v", pid, err)
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("process %d still exists after group termination", pid)
}

func waitProcess(process *ProcessGroup) <-chan error {
	done := make(chan error, 1)
	go func() { done <- process.Wait() }()
	return done
}
