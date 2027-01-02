package harness

import (
	"errors"
	"io"
	"sync"
)

type OutputStream string

const (
	OutputStdout         OutputStream = "stdout"
	OutputStderr         OutputStream = "stderr"
	OutputAny            OutputStream = "any"
	outputChunkBytes                  = 32 << 10
	maxOutputSubscribers              = 32
	maxOutputQueueDepth               = 32
)

var (
	ErrOutputFanoutClosed       = errors.New("output fanout is closed")
	ErrOutputSubscriberLimit    = errors.New("output fanout subscriber limit reached")
	ErrOutputQueueDepthTooLarge = errors.New("output fanout queue depth exceeds limit")
)

// OutputFrame is an immutable byte chunk read from a child process stream.
type OutputFrame struct {
	Stream OutputStream
	Data   []byte
}

type outputSubscriber struct {
	stream OutputStream
	frames chan OutputFrame
}

// OutputSubscription is a bounded, best-effort view of child output. When a
// consumer falls behind, its channel is closed and only that consumer detaches.
type OutputSubscription struct {
	C      <-chan OutputFrame
	cancel func()
}

// Cancel detaches the subscription and closes its frame channel.
func (s *OutputSubscription) Cancel() {
	if s != nil && s.cancel != nil {
		s.cancel()
	}
}

// Reader adapts a subscription to io.Reader for line-framed protocols. A
// subscription must be consumed either through C or through this reader.
func (s *OutputSubscription) Reader() io.Reader {
	return &OutputReader{frames: s.C}
}

// OutputReader concatenates chunks from a single output subscription.
type OutputReader struct {
	frames  <-chan OutputFrame
	pending []byte
}

// Read implements io.Reader. It returns io.EOF after the subscription closes.
func (r *OutputReader) Read(destination []byte) (int, error) {
	if len(destination) == 0 {
		return 0, nil
	}
	for len(r.pending) == 0 {
		frame, ok := <-r.frames
		if !ok {
			return 0, io.EOF
		}
		r.pending = frame.Data
	}
	n := copy(destination, r.pending)
	r.pending = r.pending[n:]
	return n, nil
}

// OutputFanout delivers each child output chunk to bounded stream subscribers.
// Publish never waits for a consumer. A full queue disconnects that consumer.
type OutputFanout struct {
	mu          sync.Mutex
	nextID      uint64
	subscribers map[uint64]*outputSubscriber
	closed      bool
}

// NewOutputFanout returns an empty fanout. Subscribe before starting a child if
// its initial output must be observed.
func NewOutputFanout() *OutputFanout {
	return &OutputFanout{subscribers: make(map[uint64]*outputSubscriber)}
}

// Subscribe creates a bounded subscription for stdout, stderr, or both.

func (f *OutputFanout) Subscribe(stream OutputStream, capacity int) (*OutputSubscription, error) {
	if stream != OutputStdout && stream != OutputStderr && stream != OutputAny {
		return nil, errors.New("output subscription stream must be stdout, stderr, or any")
	}
	if capacity < 1 {
		capacity = 1
	}
	if capacity > maxOutputQueueDepth {
		return nil, ErrOutputQueueDepthTooLarge
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.closed {
		return nil, ErrOutputFanoutClosed
	}
	if len(f.subscribers) >= maxOutputSubscribers {
		return nil, ErrOutputSubscriberLimit
	}
	frames := make(chan OutputFrame, capacity)
	f.nextID++
	id := f.nextID
	f.subscribers[id] = &outputSubscriber{stream: stream, frames: frames}
	return &OutputSubscription{
		C: frames,
		cancel: func() {
			f.mu.Lock()
			defer f.mu.Unlock()
			if subscriber, ok := f.subscribers[id]; ok {
				delete(f.subscribers, id)
				close(subscriber.frames)
			}
		},
	}, nil
}

// Publish delivers a copied frame to matching subscribers without blocking.
// It returns the number of subscribers disconnected for being behind.
func (f *OutputFanout) Publish(frame OutputFrame) int {
	if frame.Stream != OutputStdout && frame.Stream != OutputStderr {
		return 0
	}
	disconnected := 0
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.closed {
		return 0
	}
	for id, subscriber := range f.subscribers {
		if subscriber.stream != OutputAny && subscriber.stream != frame.Stream {
			continue
		}
		copyOfData := append([]byte(nil), frame.Data...)
		select {
		case subscriber.frames <- OutputFrame{Stream: frame.Stream, Data: copyOfData}:
		default:
			delete(f.subscribers, id)
			close(subscriber.frames)
			disconnected++
		}
	}
	return disconnected
}

// Close detaches all remaining consumers. It is safe to call more than once.
func (f *OutputFanout) Close() {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.closed {
		return
	}
	f.closed = true
	for id, subscriber := range f.subscribers {
		delete(f.subscribers, id)
		close(subscriber.frames)
	}
}

// PumpOutput drains a child pipe in fixed-size chunks and publishes them via a
// non-blocking fanout. A slow observer cannot stop this reader from draining.
func PumpOutput(reader io.Reader, stream OutputStream, fanout *OutputFanout) error {
	if reader == nil {
		return errors.New("output reader is required")
	}
	if stream != OutputStdout && stream != OutputStderr {
		return errors.New("output stream must be stdout or stderr")
	}
	buffer := make([]byte, outputChunkBytes)
	for {
		count, err := reader.Read(buffer)
		if count > 0 && fanout != nil {
			fanout.Publish(OutputFrame{Stream: stream, Data: buffer[:count]})
		}
		if err != nil {
			if errors.Is(err, io.EOF) {
				return nil
			}
			return err
		}
		if count == 0 {
			return io.ErrNoProgress
		}
	}
}
