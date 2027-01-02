package harness

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"sync"
)

const DefaultMaxJSONRPCFrameBytes = 16 << 20

var ErrJSONRPCFrameTooLarge = errors.New("JSON-RPC frame exceeds configured limit")

// JSONRPCMessage is one newline-delimited JSON-RPC 2.0 message.
type JSONRPCMessage struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id,omitempty"`
	Method  string          `json:"method,omitempty"`
	Params  json.RawMessage `json:"params,omitempty"`
	Result  json.RawMessage `json:"result,omitempty"`
	Error   *JSONRPCError   `json:"error,omitempty"`
}

// JSONRPCError is a protocol error returned by a peer.
type JSONRPCError struct {
	Code    int             `json:"code"`
	Message string          `json:"message"`
	Data    json.RawMessage `json:"data,omitempty"`
}

// StdioJSONRPC reads and writes one JSON-RPC message per line. A single caller
// must own Read at a time. Writes are safe to use concurrently.
type StdioJSONRPC struct {
	reader  *bufio.Reader
	writer  io.Writer
	max     int
	writeMu sync.Mutex
}

// NewStdioJSONRPC creates a line-framed transport with a 16 MiB default limit.
func NewStdioJSONRPC(reader io.Reader, writer io.Writer) *StdioJSONRPC {
	return NewStdioJSONRPCWithLimit(reader, writer, DefaultMaxJSONRPCFrameBytes)
}

// NewStdioJSONRPCWithLimit sets the maximum JSON payload size, excluding the
// newline delimiter. Limits below one byte use the default 16 MiB limit.
func NewStdioJSONRPCWithLimit(reader io.Reader, writer io.Writer, maxFrameBytes int) *StdioJSONRPC {
	if maxFrameBytes < 1 {
		maxFrameBytes = DefaultMaxJSONRPCFrameBytes
	}
	return &StdioJSONRPC{
		reader: bufio.NewReader(reader),
		writer: writer,
		max:    maxFrameBytes,
	}
}

// Read returns the next complete JSON-RPC message. It uses a bounded maximum
// line size and supports frames larger than bufio.Scanner's default limit.
func (t *StdioJSONRPC) Read() (JSONRPCMessage, error) {
	line, err := t.readLine()
	if err != nil {
		return JSONRPCMessage{}, err
	}
	line = bytes.TrimSuffix(line, []byte{'\n'})
	line = bytes.TrimSuffix(line, []byte{'\r'})
	if len(line) == 0 {
		return JSONRPCMessage{}, errors.New("empty JSON-RPC frame")
	}
	if len(line) > t.max {
		return JSONRPCMessage{}, ErrJSONRPCFrameTooLarge
	}

	var message JSONRPCMessage
	if err := json.Unmarshal(line, &message); err != nil {
		return JSONRPCMessage{}, fmt.Errorf("decode JSON-RPC frame: %w", err)
	}
	if err := message.Validate(); err != nil {
		return JSONRPCMessage{}, err
	}
	return message, nil
}

func (t *StdioJSONRPC) readLine() ([]byte, error) {
	line := make([]byte, 0, min(t.max+1, 64<<10))
	for {
		fragment, err := t.reader.ReadSlice('\n')
		if len(line)+len(fragment) > t.max+2 {
			return nil, ErrJSONRPCFrameTooLarge
		}
		line = append(line, fragment...)
		if err == nil {
			return line, nil
		}
		if errors.Is(err, bufio.ErrBufferFull) {
			continue
		}
		if errors.Is(err, io.EOF) && len(line) > 0 {
			return line, nil
		}
		return nil, err
	}
}

// Write validates and writes a complete JSON-RPC message followed by a newline.
func (t *StdioJSONRPC) Write(message JSONRPCMessage) error {
	if err := message.Validate(); err != nil {
		return err
	}
	encoded, err := json.Marshal(message)
	if err != nil {
		return fmt.Errorf("encode JSON-RPC message: %w", err)
	}
	if len(encoded) > t.max {
		return ErrJSONRPCFrameTooLarge
	}
	encoded = append(encoded, '\n')

	t.writeMu.Lock()
	defer t.writeMu.Unlock()
	for len(encoded) > 0 {
		written, writeErr := t.writer.Write(encoded)
		if writeErr != nil {
			return writeErr
		}
		if written == 0 {
			return io.ErrShortWrite
		}
		encoded = encoded[written:]
	}
	return nil
}

// Request constructs a request message while preserving the caller's ID type.
func NewJSONRPCRequest(id any, method string, params any) (JSONRPCMessage, error) {
	if method == "" {
		return JSONRPCMessage{}, errors.New("JSON-RPC method is required")
	}
	encodedID, err := json.Marshal(id)
	if err != nil {
		return JSONRPCMessage{}, fmt.Errorf("encode JSON-RPC request id: %w", err)
	}
	encodedParams, err := marshalRaw(params)
	if err != nil {
		return JSONRPCMessage{}, fmt.Errorf("encode JSON-RPC request params: %w", err)
	}
	return JSONRPCMessage{JSONRPC: "2.0", ID: encodedID, Method: method, Params: encodedParams}, nil
}

// NewJSONRPCNotification constructs a notification without a request ID.
func NewJSONRPCNotification(method string, params any) (JSONRPCMessage, error) {
	if method == "" {
		return JSONRPCMessage{}, errors.New("JSON-RPC method is required")
	}
	encodedParams, err := marshalRaw(params)
	if err != nil {
		return JSONRPCMessage{}, fmt.Errorf("encode JSON-RPC notification params: %w", err)
	}
	return JSONRPCMessage{JSONRPC: "2.0", Method: method, Params: encodedParams}, nil
}

// NewJSONRPCResponse constructs a successful response for a previously read ID.
func NewJSONRPCResponse(id json.RawMessage, result any) (JSONRPCMessage, error) {
	if len(id) == 0 {
		return JSONRPCMessage{}, errors.New("JSON-RPC response id is required")
	}
	encodedResult, err := marshalRaw(result)
	if err != nil {
		return JSONRPCMessage{}, fmt.Errorf("encode JSON-RPC result: %w", err)
	}
	return JSONRPCMessage{JSONRPC: "2.0", ID: append(json.RawMessage(nil), id...), Result: encodedResult}, nil
}

// NewJSONRPCErrorResponse constructs an error response for a previously read ID.
func NewJSONRPCErrorResponse(id json.RawMessage, rpcErr JSONRPCError) (JSONRPCMessage, error) {
	if len(id) == 0 {
		return JSONRPCMessage{}, errors.New("JSON-RPC response id is required")
	}
	return JSONRPCMessage{JSONRPC: "2.0", ID: append(json.RawMessage(nil), id...), Error: &rpcErr}, nil
}

// Validate checks the structural rules needed by the stdio harness protocol.
func (m JSONRPCMessage) Validate() error {
	if m.JSONRPC != "2.0" {
		return fmt.Errorf("unsupported JSON-RPC version %q", m.JSONRPC)
	}
	if m.Method != "" {
		if m.Result != nil || m.Error != nil {
			return errors.New("JSON-RPC request cannot contain result or error")
		}
		return nil
	}
	if len(m.ID) == 0 {
		return errors.New("JSON-RPC response id is required")
	}
	if (m.Result == nil) == (m.Error == nil) {
		return errors.New("JSON-RPC response must contain exactly one of result or error")
	}
	return nil
}

func marshalRaw(value any) (json.RawMessage, error) {
	if value == nil {
		return nil, nil
	}
	encoded, err := json.Marshal(value)
	return json.RawMessage(encoded), err
}
