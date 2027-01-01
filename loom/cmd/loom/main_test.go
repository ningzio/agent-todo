package main

import (
	"bufio"
	"context"
	"io"
	"net"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/ningzio/agent-todo/loom/internal/transport/httpapi"
)

func TestServeUntilStoppedCancelsActiveSSEHandlers(t *testing.T) {
	handlerContext, cancelHandlers := context.WithCancel(context.Background())
	defer cancelHandlers()
	handlerStarted := make(chan struct{})
	handlerStopped := make(chan struct{})
	mux := http.NewServeMux()
	handler := func(writer http.ResponseWriter, request *http.Request) {
		writer.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(writer, "data: open\n\n")
		writer.(http.Flusher).Flush()
		close(handlerStarted)
		<-request.Context().Done()
		close(handlerStopped)
	}
	httpapi.RegisterStreamRoutes(handlerContext, mux, handler, handler)
	server := &http.Server{Handler: mux}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	stopContext, stop := context.WithCancel(context.Background())
	defer stop()
	serverStopped := make(chan error, 1)
	go func() {
		serverStopped <- serveUntilStopped(stopContext, listener, server, cancelHandlers, 10*time.Second)
	}()
	response, err := http.Get("http://" + listener.Addr().String() + "/v1/agents/wakeups")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = response.Body.Close() }()
	if response.StatusCode != http.StatusOK {
		t.Fatalf("SSE response status = %d", response.StatusCode)
	}
	reader := bufio.NewReader(response.Body)
	var initial strings.Builder
	for !strings.Contains(initial.String(), "data: open") {
		line, readErr := reader.ReadString('\n')
		if readErr != nil {
			t.Fatalf("read initial SSE frame: %v", readErr)
		}
		initial.WriteString(line)
	}
	select {
	case <-handlerStarted:
	case <-time.After(time.Second):
		t.Fatal("SSE handler did not start")
	}
	streamClosed := make(chan error, 1)
	go func() {
		_, err := io.Copy(io.Discard, reader)
		streamClosed <- err
	}()
	start := time.Now()
	stop()
	select {
	case err := <-serverStopped:
		if err != nil {
			t.Fatalf("server shutdown returned error: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("server shutdown exceeded one second with an active SSE stream")
	}
	if elapsed := time.Since(start); elapsed >= time.Second {
		t.Fatalf("server shutdown took %s with an active SSE stream", elapsed)
	}
	select {
	case <-handlerStopped:
	case <-time.After(time.Second):
		t.Fatal("SSE handler did not observe shutdown context cancellation")
	}
	select {
	case err := <-streamClosed:
		if err != nil {
			t.Fatalf("read closed SSE stream: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("SSE stream did not close with graceful shutdown")
	}
}

func TestServeUntilStoppedCancelsOnlySSEAndDrainsOrdinaryHandler(t *testing.T) {
	for _, mode := range []string{"ordinary only", "with both streams"} {
		t.Run(mode, func(t *testing.T) {
			testGracefulDrain(t, mode == "with both streams")
		})
	}
}

func testGracefulDrain(t *testing.T, withStreams bool) {
	t.Helper()
	ctx, cancelStreams := context.WithCancel(context.Background())
	defer cancelStreams()
	mux := http.NewServeMux()
	ordinary := make(chan context.Context, 1)
	release := make(chan struct{})
	mux.HandleFunc("GET /ordinary", func(w http.ResponseWriter, r *http.Request) {
		ordinary <- r.Context()
		select {
		case <-r.Context().Done():
			return
		case <-release:
			_, _ = io.WriteString(w, "drained")
		}
	})
	stopped := make(chan string, 2)
	stream := func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, "data: open\n\n")
		w.(http.Flusher).Flush()
		<-r.Context().Done()
		stopped <- r.URL.Path
	}
	httpapi.RegisterStreamRoutes(ctx, mux, stream, stream)
	server := &http.Server{Handler: mux}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = server.Close() }()
	stopCtx, stop := context.WithCancel(context.Background())
	defer stop()
	done := make(chan error, 1)
	go func() { done <- serveUntilStopped(stopCtx, listener, server, cancelStreams, 10*time.Second) }()
	base := "http://" + listener.Addr().String()
	client := &http.Client{Timeout: 4 * time.Second}
	response := make(chan string, 1)
	go func() {
		resp, err := client.Get(base + "/ordinary")
		if err != nil {
			response <- err.Error()
			return
		}
		defer func() { _ = resp.Body.Close() }()
		body, err := io.ReadAll(resp.Body)
		if err != nil {
			response <- err.Error()
			return
		}
		response <- string(body)
	}()
	var inFlight context.Context
	select {
	case inFlight = <-ordinary:
	case <-time.After(time.Second):
		t.Fatal("ordinary request did not reach its handler")
	}

	var readers []*bufio.Reader
	if withStreams {
		for _, path := range []string{"/v1/agents/wakeups", "/v1/tasks/00000000-0000-0000-0000-000000000001/events"} {
			resp, err := client.Get(base + path)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = resp.Body.Close() }()
			reader := bufio.NewReader(resp.Body)
			if line, err := reader.ReadString('\n'); err != nil || line != "data: open\n" {
				t.Fatalf("%s initial frame = %q, %v", path, line, err)
			}
			readers = append(readers, reader)
		}
	}

	start := time.Now()
	stop()
	deadline := time.After(time.Second)
	select {
	case <-ctx.Done():
	case <-deadline:
		t.Fatal("shutdown did not begin")
	}
	for range readers {
		select {
		case path := <-stopped:
			t.Logf("stream handler stopped: %s", path)
		case <-deadline:
			t.Fatal("stream handler did not stop")
		}
	}
	// Wait for the streams to close on the wire while the ordinary request
	// is still held. A forced connection close must not satisfy this check.
	for _, reader := range readers {
		if _, err := io.Copy(io.Discard, reader); err != nil {
			t.Fatalf("stream did not end cleanly: %v", err)
		}
	}
	if err := inFlight.Err(); err != nil {
		t.Fatalf("ordinary request cancelled before drain: %v", err)
	}
	close(release)
	select {
	case body := <-response:
		if body != "drained" {
			t.Fatalf("ordinary response = %q", body)
		}
	case <-deadline:
		t.Fatal("ordinary request did not complete")
	}
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-deadline:
		t.Fatal("graceful shutdown exceeded one second")
	}
	if elapsed := time.Since(start); elapsed >= time.Second {
		t.Fatalf("shutdown took %v", elapsed)
	} else {
		t.Logf("ordinary request drained, shutdown took %v", elapsed)
	}
}
