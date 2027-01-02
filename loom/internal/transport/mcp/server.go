package mcp

import (
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/ningzio/agent-todo/loom/internal/hub"
	"github.com/ningzio/agent-todo/loom/model"
)

const (
	protocolVersion = "2025-03-26"
	endpointPath    = "/mcp"
	maxRequestBytes = 2 << 20
)

const initializeInstructions = "Use artifact references instead of embedding file contents. Bind execution writes to task_id, attempt_id, and fence. Reuse the same idempotency_key and payload when retrying a create or submit call."

type Server struct {
	service  *hub.Service
	shutdown context.Context
	mu       sync.RWMutex
	sessions map[string]*session
}

type session struct {
	id                string
	tokenID           model.ID
	ownerID           model.ID
	agentID           model.ID
	credentialID      model.ID
	credentialVersion int64
	mu                sync.Mutex
	lastToolNames     []string
	subscriptions     map[model.ID]int64
	receipts          map[string]callReceipt
	closed            chan struct{}
	closeOnce         sync.Once
}

type callReceipt struct {
	digest string
	result json.RawMessage
}

type rpcRequest struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id"`
	Method  string          `json:"method"`
	Params  json.RawMessage `json:"params"`
}

type rpcResponse struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id"`
	Result  any             `json:"result,omitempty"`
	Error   *rpcError       `json:"error,omitempty"`
}

type rpcError struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
	Data    any    `json:"data,omitempty"`
}

type initializeParams struct {
	ProtocolVersion string                     `json:"protocolVersion"`
	Capabilities    map[string]json.RawMessage `json:"capabilities"`
	ClientInfo      map[string]json.RawMessage `json:"clientInfo"`
	Meta            map[string]json.RawMessage `json:"_meta"`
}

type toolCallParams struct {
	Name      string          `json:"name"`
	Arguments json.RawMessage `json:"arguments"`
}

type toolListResult struct {
	Tools []toolDefinition `json:"tools"`
}

func New(shutdown context.Context, service *hub.Service) *Server {
	if shutdown == nil {
		shutdown = context.Background()
	}
	return &Server{service: service, shutdown: shutdown, sessions: make(map[string]*session)}
}

func (server *Server) ServeHTTP(writer http.ResponseWriter, request *http.Request) {
	switch request.Method {
	case http.MethodPost:
		server.post(writer, request)
	case http.MethodGet:
		server.get(writer, request)
	case http.MethodDelete:
		server.delete(writer, request)
	default:
		writer.Header().Set("Allow", "POST, GET, DELETE")
		writer.WriteHeader(http.StatusMethodNotAllowed)
	}
}

func (server *Server) post(writer http.ResponseWriter, request *http.Request) {
	if !strings.Contains(strings.ToLower(request.Header.Get("Content-Type")), "application/json") {
		writer.WriteHeader(http.StatusUnsupportedMediaType)
		return
	}
	if accept := request.Header.Get("Accept"); accept != "" && !strings.Contains(accept, "application/json") && !strings.Contains(accept, "text/event-stream") {
		writer.WriteHeader(http.StatusNotAcceptable)
		return
	}
	principal, ok := server.authenticate(writer, request)
	if !ok {
		return
	}
	request.Body = http.MaxBytesReader(writer, request.Body, maxRequestBytes)
	decoder := json.NewDecoder(request.Body)
	decoder.DisallowUnknownFields()
	var message rpcRequest
	if err := decoder.Decode(&message); err != nil {
		writeRPCError(writer, nil, -32700, "parse error", http.StatusBadRequest)
		return
	}
	var extra any
	if err := decoder.Decode(&extra); !errors.Is(err, io.EOF) {
		writeRPCError(writer, message.ID, -32600, "invalid request", http.StatusBadRequest)
		return
	}
	if message.JSONRPC != "2.0" || strings.TrimSpace(message.Method) == "" {
		writeRPCError(writer, message.ID, -32600, "invalid request", http.StatusBadRequest)
		return
	}
	if message.Method == "initialize" {
		server.initialize(writer, request, principal, message)
		return
	}
	if !hasRPCID(message.ID) {
		server.notification(writer, request, principal, message)
		return
	}
	sess, valid := server.requireSession(writer, request, principal)
	if !valid {
		return
	}
	switch message.Method {
	case "ping":
		writeRPCResult(writer, message.ID, map[string]any{})
	case "tools/list":
		defs := definitionsFor(principal.Scopes)
		sess.updateToolNames(toolNames(defs))
		writeRPCResult(writer, message.ID, toolListResult{Tools: defs})
	case "tools/call":
		var params toolCallParams
		if err := strictDecode(message.Params, &params); err != nil || params.Name == "" {
			writeRPCError(writer, message.ID, -32602, "invalid params", http.StatusOK)
			return
		}
		definition, exists := definitionByName(params.Name)
		if !exists || !principal.Allows(definition.Scope) {
			writeRPCResult(writer, message.ID, toolFailure("tool is not available for this credential"))
			return
		}
		result, err := server.callTool(request.Context(), sess, principal, params.Name, params.Arguments)
		if err != nil {
			writeRPCResult(writer, message.ID, toolFailure(publicError(err)))
			return
		}
		if params.Name == "token_revoke" {
			var args tokenRevokeArgs
			if strictDecode(params.Arguments, &args) == nil {
				server.closeTokenSessions(args.TokenID)
			}
		}
		writeRPCResult(writer, message.ID, toolSuccess(result))
	default:
		writeRPCError(writer, message.ID, -32601, "method not found", http.StatusOK)
	}
}

func (server *Server) initialize(writer http.ResponseWriter, request *http.Request, principal hub.Principal, message rpcRequest) {
	if request.Header.Get("Mcp-Session-Id") != "" {
		writeRPCError(writer, message.ID, -32600, "initialize cannot reuse a session", http.StatusBadRequest)
		return
	}
	var params initializeParams
	if len(message.Params) != 0 && strictDecode(message.Params, &params) != nil {
		writeRPCError(writer, message.ID, -32602, "invalid params", http.StatusBadRequest)
		return
	}
	version := protocolVersion
	if params.ProtocolVersion != "" {
		version = params.ProtocolVersion
	}
	id, err := model.NewID()
	if err != nil {
		writeRPCError(writer, message.ID, -32603, "internal error", http.StatusInternalServerError)
		return
	}
	sess := &session{id: string(id), tokenID: principal.TokenID, ownerID: principal.OwnerID, agentID: principal.AgentID, credentialID: principal.CredentialID,
		credentialVersion: principal.CredentialVersion, lastToolNames: toolNames(definitionsFor(principal.Scopes)), subscriptions: make(map[model.ID]int64), receipts: make(map[string]callReceipt), closed: make(chan struct{})}
	server.mu.Lock()
	server.sessions[sess.id] = sess
	server.mu.Unlock()
	writer.Header().Set("Mcp-Session-Id", sess.id)
	writeRPCResult(writer, message.ID, map[string]any{
		"protocolVersion": version,
		"capabilities":    map[string]any{"tools": map[string]any{"listChanged": true}},
		"serverInfo":      map[string]any{"name": "loom", "version": "0.2.0"},
		"instructions":    initializeInstructions,
	})
}

func (server *Server) notification(writer http.ResponseWriter, request *http.Request, principal hub.Principal, message rpcRequest) {
	sess, valid := server.requireSession(writer, request, principal)
	if !valid {
		return
	}
	if message.Method == "notifications/initialized" || message.Method == "notifications/cancelled" {
		writer.WriteHeader(http.StatusAccepted)
		return
	}
	if message.Method == "notifications/tools/list_changed" {
		// This direction is not supported as an authority update. The server owns the list.
		_ = sess
		writer.WriteHeader(http.StatusAccepted)
		return
	}
	writer.WriteHeader(http.StatusAccepted)
}

func (server *Server) get(writer http.ResponseWriter, request *http.Request) {
	if !strings.Contains(request.Header.Get("Accept"), "text/event-stream") {
		writer.WriteHeader(http.StatusNotAcceptable)
		return
	}
	principal, ok := server.authenticate(writer, request)
	if !ok {
		return
	}
	sess, valid := server.requireSession(writer, request, principal)
	if !valid {
		return
	}
	flusher, ok := writer.(http.Flusher)
	if !ok {
		writer.WriteHeader(http.StatusInternalServerError)
		return
	}
	writer.Header().Set("Content-Type", "text/event-stream")
	writer.Header().Set("Cache-Control", "no-cache")
	writer.Header().Set("X-Accel-Buffering", "no")
	writer.WriteHeader(http.StatusOK)
	flusher.Flush()
	interval := time.NewTicker(500 * time.Millisecond)
	defer interval.Stop()
	for {
		select {
		case <-request.Context().Done():
			return
		case <-server.shutdown.Done():
			server.closeSession(sess)
			return
		case <-sess.closed:
			return
		case <-interval.C:
		}
		current, err := server.service.Authenticate(request.Context(), bearer(request))
		if err != nil || !sess.matches(current) {
			server.closeSession(sess)
			return
		}
		defs := definitionsFor(current.Scopes)
		if sess.updateToolNames(toolNames(defs)) {
			if !writeSSE(writer, flusher, "", map[string]any{"jsonrpc": "2.0", "method": "notifications/tools/list_changed"}) {
				return
			}
		}
		projects := sess.subscriptionSnapshot()
		for projectID, cursor := range projects {
			page, err := server.service.PollEvents(request.Context(), current, projectID, cursor, 64)
			if err != nil {
				server.closeSession(sess)
				return
			}
			for _, event := range page.Events {
				message := map[string]any{"jsonrpc": "2.0", "method": "notifications/message", "params": map[string]any{
					"level": "info", "logger": "loom", "data": event,
				}}
				if !writeSSE(writer, flusher, fmt.Sprint(event.Cursor), message) {
					return
				}
				sess.advanceCursor(projectID, event.Cursor)
			}
		}
	}
}

func (server *Server) delete(writer http.ResponseWriter, request *http.Request) {
	principal, ok := server.authenticate(writer, request)
	if !ok {
		return
	}
	sess, valid := server.requireSession(writer, request, principal)
	if !valid {
		return
	}
	server.closeSession(sess)
	writer.WriteHeader(http.StatusNoContent)
}

func (server *Server) authenticate(writer http.ResponseWriter, request *http.Request) (hub.Principal, bool) {
	value := bearer(request)
	if value == "" || len(value) > 520 {
		writer.Header().Set("WWW-Authenticate", "Bearer")
		writer.WriteHeader(http.StatusUnauthorized)
		return hub.Principal{}, false
	}
	principal, err := server.service.Authenticate(request.Context(), value)
	if err != nil {
		writer.Header().Set("WWW-Authenticate", "Bearer")
		writer.WriteHeader(http.StatusUnauthorized)
		return hub.Principal{}, false
	}
	return principal, true
}

func bearer(request *http.Request) string {
	value := request.Header.Get("Authorization")
	credential, ok := strings.CutPrefix(value, "Bearer ")
	if !ok || credential == "" || strings.ContainsAny(credential, " \r\n\t") {
		return ""
	}
	return credential
}

func (server *Server) requireSession(writer http.ResponseWriter, request *http.Request, principal hub.Principal) (*session, bool) {
	id := request.Header.Get("Mcp-Session-Id")
	if id == "" {
		writer.WriteHeader(http.StatusBadRequest)
		return nil, false
	}
	server.mu.RLock()
	sess := server.sessions[id]
	server.mu.RUnlock()
	if sess == nil || !sess.matches(principal) {
		writer.WriteHeader(http.StatusNotFound)
		return nil, false
	}
	select {
	case <-sess.closed:
		writer.WriteHeader(http.StatusNotFound)
		return nil, false
	default:
	}
	return sess, true
}

func (session *session) matches(principal hub.Principal) bool {
	return session != nil && session.tokenID == principal.TokenID && session.ownerID == principal.OwnerID && session.agentID == principal.AgentID &&
		session.credentialID == principal.CredentialID && session.credentialVersion == principal.CredentialVersion
}

func (server *Server) closeSession(sess *session) {
	if sess == nil {
		return
	}
	sess.closeOnce.Do(func() { close(sess.closed) })
	server.mu.Lock()
	delete(server.sessions, sess.id)
	server.mu.Unlock()
}

func (server *Server) closeTokenSessions(tokenID model.ID) {
	server.mu.RLock()
	var matches []*session
	for _, sess := range server.sessions {
		if sess.tokenID == tokenID {
			matches = append(matches, sess)
		}
	}
	server.mu.RUnlock()
	for _, sess := range matches {
		server.closeSession(sess)
	}
}

func (sess *session) updateToolNames(names []string) bool {
	names = append([]string(nil), names...)
	sort.Strings(names)
	sess.mu.Lock()
	defer sess.mu.Unlock()
	if equalStrings(sess.lastToolNames, names) {
		return false
	}
	sess.lastToolNames = names
	return true
}

func (sess *session) addSubscription(project model.ID, cursor int64) {
	sess.mu.Lock()
	defer sess.mu.Unlock()
	if _, exists := sess.subscriptions[project]; !exists && len(sess.subscriptions) >= 32 {
		return
	}
	if previous, ok := sess.subscriptions[project]; !ok || cursor < previous {
		sess.subscriptions[project] = cursor
	}
}

func (sess *session) subscriptionSnapshot() map[model.ID]int64 {
	sess.mu.Lock()
	defer sess.mu.Unlock()
	copyOf := make(map[model.ID]int64, len(sess.subscriptions))
	for project, cursor := range sess.subscriptions {
		copyOf[project] = cursor
	}
	return copyOf
}

func (sess *session) advanceCursor(project model.ID, cursor int64) {
	sess.mu.Lock()
	defer sess.mu.Unlock()
	if current, ok := sess.subscriptions[project]; ok && cursor > current {
		sess.subscriptions[project] = cursor
	}
}

func writeSSE(writer http.ResponseWriter, flusher http.Flusher, id string, message any) bool {
	encoded, err := json.Marshal(message)
	if err != nil {
		return false
	}
	if id != "" {
		if _, err := fmt.Fprintf(writer, "id: %s\n", id); err != nil {
			return false
		}
	}
	if _, err := fmt.Fprintf(writer, "event: message\ndata: %s\n\n", encoded); err != nil {
		return false
	}
	flusher.Flush()
	return true
}

func (server *Server) callTool(ctx context.Context, sess *session, principal hub.Principal, name string, raw json.RawMessage) (any, error) {
	return dispatchTool(ctx, server.service, sess, principal, name, raw)
}

func toolSuccess(value any) map[string]any {
	encoded, err := json.Marshal(value)
	if err != nil {
		return toolFailure("result encoding failed")
	}
	return map[string]any{"content": []any{map[string]any{"type": "text", "text": string(encoded)}}, "structuredContent": value, "isError": false}
}

func toolFailure(message string) map[string]any {
	return map[string]any{"content": []any{map[string]any{"type": "text", "text": message}}, "isError": true}
}

func publicError(err error) string {
	switch {
	case errors.Is(err, hub.ErrUnauthorized):
		return "unauthorized"
	case errors.Is(err, hub.ErrForbidden):
		return "forbidden"
	case errors.Is(err, hub.ErrNotFound):
		return "not found"
	case errors.Is(err, hub.ErrConflict):
		return "conflict"
	default:
		return "request failed"
	}
}

func strictDecode(raw json.RawMessage, target any) error {
	if len(raw) == 0 {
		raw = json.RawMessage(`{}`)
	}
	decoder := json.NewDecoder(strings.NewReader(string(raw)))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(target); err != nil {
		return err
	}
	var extra any
	if err := decoder.Decode(&extra); !errors.Is(err, io.EOF) {
		return errors.New("trailing JSON")
	}
	return nil
}

func hasRPCID(id json.RawMessage) bool { return len(id) > 0 && string(id) != "null" }

func writeRPCResult(writer http.ResponseWriter, id json.RawMessage, result any) {
	if len(id) == 0 {
		id = json.RawMessage("null")
	}
	writer.Header().Set("Content-Type", "application/json")
	writer.WriteHeader(http.StatusOK)
	_ = json.NewEncoder(writer).Encode(rpcResponse{JSONRPC: "2.0", ID: id, Result: result})
}

func writeRPCError(writer http.ResponseWriter, id json.RawMessage, code int, message string, status int) {
	if len(id) == 0 {
		id = json.RawMessage("null")
	}
	writer.Header().Set("Content-Type", "application/json")
	writer.WriteHeader(status)
	_ = json.NewEncoder(writer).Encode(rpcResponse{JSONRPC: "2.0", ID: id, Error: &rpcError{Code: code, Message: message}})
}

func equalStrings(left, right []string) bool {
	if len(left) != len(right) {
		return false
	}
	for index := range left {
		if subtle.ConstantTimeCompare([]byte(left[index]), []byte(right[index])) != 1 {
			return false
		}
	}
	return true
}

func endpoint() string { return endpointPath }
