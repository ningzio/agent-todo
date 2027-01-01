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
		Handler: cancelSSEHandlersOnShutdown(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
			writer.Header().Set("Content-Type", "text/event-stream")
			_, _ = io.WriteString(writer, "data: open\n\n")
			writer.(http.Flusher).Flush()
			close(handlerStarted)
			<-request.Context().Done()
			close(handlerStopped)
		}), handlerContext),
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

func TestServeUntilStoppedCancelsOnlySSEAndDrainsOrdinaryHandler(t *testing.T) {
	shutdownContext, cancelSSE := context.WithCancel(context.Background())
	defer cancelSSE()
	ordinaryStarted := make(chan struct{})
	ordinaryCanceled := make(chan struct{}, 1)
	releaseOrdinary := make(chan struct{})
	ordinaryFinished := make(chan struct{})
	streamStarted := make(chan string, 2)
	streamStopped := make(chan string, 2)
	handler := http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		if request.URL.Path == "/ordinary" {
			close(ordinaryStarted)
			select {
			case <-request.Context().Done():
				ordinaryCanceled <- struct{}{}
				return
			case <-releaseOrdinary:
			}
			_, _ = io.WriteString(writer, "drained")
			close(ordinaryFinished)
			return
		}
		writer.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(writer, "data: open\n\n")
		writer.(http.Flusher).Flush()
		streamStarted <- request.URL.Path
		<-request.Context().Done()
		streamStopped <- request.URL.Path
	})
	server := &http.Server{Handler: cancelSSEHandlersOnShutdown(handler, shutdownContext)}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	stopContext, stop := context.WithCancel(context.Background())
	defer stop()
	serverStopped := make(chan error, 1)
	go func() {
		serverStopped <- serveUntilStopped(stopContext, listener, server, cancelSSE, 10*time.Second)
	}()
	baseURL := "http://" + listener.Addr().String()
	type ordinaryResult struct {
		body string
		err  error
	}
	ordinaryResponse := make(chan ordinaryResult, 1)
	go func() {
		response, err := http.Get(baseURL + "/ordinary")
		if err != nil {
			ordinaryResponse <- ordinaryResult{err: err}
			return
		}
		defer func() { _ = response.Body.Close() }()
		body, err := io.ReadAll(response.Body)
		ordinaryResponse <- ordinaryResult{body: string(body), err: err}
	}()
	select {
	case <-ordinaryStarted:
	case <-time.After(time.Second):
		t.Fatal("ordinary handler did not start")
	}
	streamReaders := make([]*bufio.Reader, 0, 2)
	for _, path := range []string{"/v1/agents/wakeups", "/v1/tasks/00000000-0000-0000-0000-000000000001/events"} {
		response, err := http.Get(baseURL + path)
		if err != nil {
			t.Fatal(err)
		}
		defer func(body io.ReadCloser) { _ = body.Close() }(response.Body)
		reader := bufio.NewReader(response.Body)
		var initial strings.Builder
		for !strings.Contains(initial.String(), "data: open") {
			line, readErr := reader.ReadString('\n')
			if readErr != nil {
				_ = response.Body.Close()
				t.Fatalf("read initial SSE frame for %s: %v", path, readErr)
			}
			initial.WriteString(line)
		}
		streamReaders = append(streamReaders, reader)
	}
	for range streamReaders {
		select {
		case <-streamStarted:
		case <-time.After(time.Second):
			t.Fatal("SSE handler did not start")
		}
	}
	streamClosed := make(chan error, len(streamReaders))
	for _, reader := range streamReaders {
		go func(reader *bufio.Reader) {
			_, err := io.Copy(io.Discard, reader)
			streamClosed <- err
		}(reader)
	}
	stop()
	for range streamReaders {
		select {
		case <-streamStopped:
		case <-time.After(time.Second):
			t.Fatal("an SSE handler did not observe shutdown cancellation")
		}
	}
	select {
	case <-ordinaryCanceled:
		t.Fatal("ordinary handler context was cancelled during graceful shutdown")
	default:
	}
	close(releaseOrdinary)
	select {
	case result := <-ordinaryResponse:
		if result.err != nil || result.body != "drained" {
			t.Fatalf("ordinary response body=%q err=%v", result.body, result.err)
		}
	case <-time.After(time.Second):
		t.Fatal("ordinary handler did not finish its graceful response")
	}
	select {
	case err := <-serverStopped:
		if err != nil {
			t.Fatalf("server shutdown returned error: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("server shutdown exceeded one second after draining ordinary request")
	}
	select {
	case <-ordinaryFinished:
	default:
		t.Fatal("ordinary handler did not finish")
	}
	for range streamReaders {
		select {
		case err := <-streamClosed:
			if err != nil {
				t.Fatalf("read closed SSE stream: %v", err)
			}
		case <-time.After(time.Second):
			t.Fatal("SSE stream remained open after shutdown")
		}
	}
}
