package harness

import (
	"bytes"
	"encoding/json"
	"errors"
	"strings"
	"testing"
)

func TestStdioJSONRPCReadsAndWritesFrameOverFourMiB(t *testing.T) {
	largeValue := strings.Repeat("x", 5<<20)
	request, err := NewJSONRPCRequest("large-1", "session/prompt", map[string]string{"input": largeValue})
	if err != nil {
		t.Fatalf("NewJSONRPCRequest() error = %v", err)
	}

	var output bytes.Buffer
	writer := NewStdioJSONRPCWithLimit(strings.NewReader(""), &output, 8<<20)
	if err := writer.Write(request); err != nil {
		t.Fatalf("Write() error = %v", err)
	}
	if bytes.Count(output.Bytes(), []byte{'\n'}) != 1 {
		t.Fatalf("expected one newline-delimited frame, got %d", bytes.Count(output.Bytes(), []byte{'\n'}))
	}
	if len(output.Bytes()) <= 4<<20 {
		t.Fatalf("test frame is not larger than four MiB: %d bytes", len(output.Bytes()))
	}

	reader := NewStdioJSONRPCWithLimit(bytes.NewReader(output.Bytes()), nil, 8<<20)
	message, err := reader.Read()
	if err != nil {
		t.Fatalf("Read() error = %v", err)
	}
	if message.Method != "session/prompt" || string(message.ID) != `"large-1"` {
		t.Fatalf("unexpected message envelope: %+v", message)
	}
	var params struct {
		Input string `json:"input"`
	}
	if err := json.Unmarshal(message.Params, &params); err != nil {
		t.Fatalf("decode params: %v", err)
	}
	if len(params.Input) != len(largeValue) {
		t.Fatalf("input bytes = %d, want %d", len(params.Input), len(largeValue))
	}
}

func TestStdioJSONRPCRejectsOversizedFrame(t *testing.T) {
	transport := NewStdioJSONRPCWithLimit(strings.NewReader(`{"jsonrpc":"2.0","method":"large","params":{"v":"0123456789"}}`+"\n"), &bytes.Buffer{}, 16)
	if _, err := transport.Read(); !errors.Is(err, ErrJSONRPCFrameTooLarge) {
		t.Fatalf("Read() error = %v, want ErrJSONRPCFrameTooLarge", err)
	}
}

func TestStdioJSONRPCRequestResponseHelpers(t *testing.T) {
	request, err := NewJSONRPCRequest(7, "initialize", map[string]string{"client": "test"})
	if err != nil {
		t.Fatalf("NewJSONRPCRequest() error = %v", err)
	}
	if err := request.Validate(); err != nil {
		t.Fatalf("request Validate() error = %v", err)
	}
	response, err := NewJSONRPCResponse(request.ID, map[string]bool{"ready": true})
	if err != nil {
		t.Fatalf("NewJSONRPCResponse() error = %v", err)
	}
	if err := response.Validate(); err != nil {
		t.Fatalf("response Validate() error = %v", err)
	}
	if _, err := NewJSONRPCErrorResponse(request.ID, JSONRPCError{Code: -1, Message: "failure"}); err != nil {
		t.Fatalf("NewJSONRPCErrorResponse() error = %v", err)
	}
	if _, err := NewJSONRPCNotification("initialized", nil); err != nil {
		t.Fatalf("NewJSONRPCNotification() error = %v", err)
	}
}
