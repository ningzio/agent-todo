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
)

func TestServeUntilStoppedCancelsActiveSSEHandlers(t *testing.T) {
	handlerContext, cancelHandlers := context.WithCancel(context.Background())
	defer cancelHandlers()
	handlerStarted := make(chan struct{})
	handlerStopped := make(chan struct{})
	server := &http.Server{
		Handler: http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
			writer.Header().Set("Content-Type", "text/event-stream")
			_, _ = io.WriteString(writer, "data: open\n\n")
			writer.(http.Flusher).Flush()
			close(handlerStarted)
			<-request.Context().Done()
			close(handlerStopped)
		}),
		BaseContext: func(net.Listener) context.Context { return handlerContext },
	}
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
