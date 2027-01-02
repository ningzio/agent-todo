package harness

import (
	"errors"
	"io"
	"strings"
	"testing"
)

func TestOutputFanoutDisconnectsSlowConsumer(t *testing.T) {
	fanout := NewOutputFanout()
	subscription, err := fanout.Subscribe(OutputStdout, 1)
	if err != nil {
		t.Fatalf("Subscribe() error = %v", err)
	}
	if disconnected := fanout.Publish(OutputFrame{Stream: OutputStdout, Data: []byte("first")}); disconnected != 0 {
		t.Fatalf("first publish disconnected %d subscribers", disconnected)
	}
	if disconnected := fanout.Publish(OutputFrame{Stream: OutputStdout, Data: []byte("second")}); disconnected != 1 {
		t.Fatalf("second publish disconnected %d subscribers, want 1", disconnected)
	}
	if _, ok := <-subscription.C; !ok {
		t.Fatal("buffered frame was lost when the slow consumer was disconnected")
	}
	if _, ok := <-subscription.C; ok {
		t.Fatal("slow subscription channel remained open")
	}
}

func TestPumpOutputDrainsWithoutSubscribers(t *testing.T) {
	reader := strings.NewReader(strings.Repeat("x", 3<<20))
	if err := PumpOutput(reader, OutputStderr, NewOutputFanout()); err != nil {
		t.Fatalf("PumpOutput() error = %v", err)
	}
}

func TestOutputReaderConcatenatesFrames(t *testing.T) {
	fanout := NewOutputFanout()
	subscription, err := fanout.Subscribe(OutputStdout, 2)
	if err != nil {
		t.Fatalf("Subscribe() error = %v", err)
	}
	fanout.Publish(OutputFrame{Stream: OutputStdout, Data: []byte("one")})
	fanout.Publish(OutputFrame{Stream: OutputStdout, Data: []byte("two")})
	fanout.Close()
	data, err := io.ReadAll(subscription.Reader())
	if err != nil {
		t.Fatalf("ReadAll() error = %v", err)
	}
	if string(data) != "onetwo" {
		t.Fatalf("concatenated output = %q, want onetwo", data)
	}
}

func TestOutputFanoutRejectsOversizedQueue(t *testing.T) {
	fanout := NewOutputFanout()
	if _, err := fanout.Subscribe(OutputStdout, maxOutputQueueDepth+1); !errors.Is(err, ErrOutputQueueDepthTooLarge) {
		t.Fatalf("Subscribe() error = %v, want ErrOutputQueueDepthTooLarge", err)
	}
}
