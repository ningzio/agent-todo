package httpapi

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/ningzio/agent-todo/loom/internal/hub"
	"github.com/ningzio/agent-todo/loom/internal/platform/postgres"
	mcptransport "github.com/ningzio/agent-todo/loom/internal/transport/mcp"
	"github.com/ningzio/agent-todo/loom/model"
)

const jsonBodyLimit = 2 << 20

var errBadRequest = errors.New("bad request")

type Server struct {
	service *hub.Service
	mux     *http.ServeMux
}

func New(service *hub.Service) *Server {
	return NewWithStreamShutdown(context.Background(), service)
}

// NewWithStreamShutdown stops the two long-lived streams when shutdown is
// cancelled. Ordinary requests keep their original HTTP request contexts.
func NewWithStreamShutdown(shutdown context.Context, service *hub.Service) *Server {
	server := &Server{service: service, mux: http.NewServeMux()}
	server.routes(shutdown)
	return server
}

func (server *Server) ServeHTTP(writer http.ResponseWriter, request *http.Request) {
	server.mux.ServeHTTP(writer, request)
}

func (server *Server) routes(shutdown context.Context) {
	server.mux.HandleFunc("GET /healthz", server.health)
	server.mux.HandleFunc("POST /v1/tokens/revoke", server.auth(server.revokeToken))
	server.mux.HandleFunc("POST /v1/agents/register", server.auth(server.registerAgent))
	server.mux.HandleFunc("POST /v1/agents/heartbeat", server.auth(server.heartbeat))
	server.mux.HandleFunc("POST /v1/agents/deregister", server.auth(server.deregister))
	server.mux.HandleFunc("POST /v1/workflows", server.auth(server.createWorkflow))
	server.mux.HandleFunc("GET /v1/workflows/{workflowID}", server.auth(server.getWorkflow))
	server.mux.HandleFunc("DELETE /v1/workflows/{workflowID}", server.auth(server.cancelWorkflow))
	server.mux.HandleFunc("POST /v1/tasks/claim", server.auth(server.claim))
	server.mux.HandleFunc("POST /v1/tasks/start", server.auth(server.start))
	server.mux.HandleFunc("POST /v1/tasks/progress", server.auth(server.progress))
	server.mux.HandleFunc("POST /v1/tasks/renew", server.auth(server.renew))
	server.mux.HandleFunc("POST /v1/tasks/submit", server.auth(server.submit))
	RegisterStreamRoutes(shutdown, server.mux, server.auth(server.wakeups), server.auth(server.taskEvents))
	server.mux.HandleFunc("POST /v1/subscriptions", server.auth(server.subscription))
	server.mux.HandleFunc("POST /v1/blobs", server.auth(server.uploadBlob))
	server.mux.HandleFunc("GET /v1/artifacts/{artifactID}", server.auth(server.readArtifact))
	server.mux.HandleFunc("GET /v1/results/{resultID}", server.auth(server.getResult))
	server.mux.Handle("/mcp", mcptransport.New(shutdown, server.service))
}

// RegisterStreamRoutes applies cancellation to the handlers selected by
// ServeMux, including HEAD requests matched by its GET patterns.
func RegisterStreamRoutes(shutdown context.Context, mux *http.ServeMux, wakeups, taskEvents http.HandlerFunc) {
	stream := func(next http.HandlerFunc) http.HandlerFunc {
		return func(w http.ResponseWriter, r *http.Request) {
			ctx, cancel := context.WithCancel(r.Context())
			defer cancel()
			stop := context.AfterFunc(shutdown, cancel)
			defer stop()
			next(w, r.WithContext(ctx))
		}
	}
	mux.HandleFunc("GET /v1/agents/wakeups", stream(wakeups))
	mux.HandleFunc("GET /v1/tasks/{taskID}/events", stream(taskEvents))
}

type principalKey struct{}

func (server *Server) auth(next http.HandlerFunc) http.HandlerFunc {
	return func(writer http.ResponseWriter, request *http.Request) {
		authorization := request.Header.Get("Authorization")
		if !strings.HasPrefix(authorization, "Bearer ") || len(authorization) <= len("Bearer ") || len(authorization) > 520 {
			writeError(writer, hub.ErrUnauthorized)
			return
		}
		principal, err := server.service.Authenticate(request.Context(), strings.TrimPrefix(authorization, "Bearer "))
		if err != nil {
			writeError(writer, err)
			return
		}
		next(writer, request.WithContext(context.WithValue(request.Context(), principalKey{}, principal)))
	}
}

func currentPrincipal(request *http.Request) hub.Principal {
	principal, _ := request.Context().Value(principalKey{}).(hub.Principal)
	return principal
}

func (server *Server) health(writer http.ResponseWriter, request *http.Request) {
	if err := server.service.Database().PingContext(request.Context()); err != nil {
		writeJSON(writer, http.StatusServiceUnavailable, map[string]string{"status": "unavailable"})
		return
	}
	writeJSON(writer, http.StatusOK, map[string]string{"status": "ok"})
}

func (server *Server) revokeToken(writer http.ResponseWriter, request *http.Request) {
	if err := server.service.RevokePAT(request.Context(), currentPrincipal(request)); err != nil {
		writeError(writer, err)
		return
	}
	writeJSON(writer, http.StatusOK, map[string]string{"status": "revoked"})
}

func (server *Server) registerAgent(writer http.ResponseWriter, request *http.Request) {
	var card hub.AgentCard
	if err := decodeJSON(writer, request, &card); err != nil {
		writeError(writer, err)
		return
	}
	instance, err := server.service.RegisterAgent(request.Context(), currentPrincipal(request), card)
	if err != nil {
		writeError(writer, err)
		return
	}
	writeJSON(writer, http.StatusCreated, instance)
}

type instanceRequest struct {
	InstanceID model.ID `json:"instance_id"`
	Generation int64    `json:"instance_generation"`
}

func (server *Server) heartbeat(writer http.ResponseWriter, request *http.Request) {
	var body instanceRequest
	if err := decodeJSON(writer, request, &body); err != nil {
		writeError(writer, err)
		return
	}
	if err := server.service.Heartbeat(request.Context(), currentPrincipal(request), body.InstanceID, body.Generation); err != nil {
		writeError(writer, err)
		return
	}
	writeJSON(writer, http.StatusOK, map[string]string{"status": "active"})
}

func (server *Server) deregister(writer http.ResponseWriter, request *http.Request) {
	var body instanceRequest
	if err := decodeJSON(writer, request, &body); err != nil {
		writeError(writer, err)
		return
	}
	if err := server.service.DeregisterAgent(request.Context(), currentPrincipal(request), body.InstanceID, body.Generation); err != nil {
		writeError(writer, err)
		return
	}
	writeJSON(writer, http.StatusOK, map[string]string{"status": "revoked"})
}

func (server *Server) createWorkflow(writer http.ResponseWriter, request *http.Request) {
	var body hub.WorkflowRequest
	if err := decodeJSON(writer, request, &body); err != nil {
		writeError(writer, err)
		return
	}
	workflow, err := server.service.CreateWorkflow(request.Context(), currentPrincipal(request), body)
	if err != nil {
		writeError(writer, err)
		return
	}
	writeJSON(writer, http.StatusCreated, workflow)
}

func (server *Server) getWorkflow(writer http.ResponseWriter, request *http.Request) {
	id, err := pathID(request, "workflowID")
	if err != nil {
		writeError(writer, err)
		return
	}
	workflow, err := server.service.GetWorkflow(request.Context(), currentPrincipal(request), id)
	if err != nil {
		writeError(writer, err)
		return
	}
	writeJSON(writer, http.StatusOK, workflow)
}

type cancelRequest struct {
	InstanceID model.ID `json:"instance_id"`
	Generation int64    `json:"instance_generation"`
}

func (server *Server) cancelWorkflow(writer http.ResponseWriter, request *http.Request) {
	id, err := pathID(request, "workflowID")
	if err != nil {
		writeError(writer, err)
		return
	}
	var body cancelRequest
	if err := decodeJSON(writer, request, &body); err != nil {
		writeError(writer, err)
		return
	}
	if err := server.service.CancelWorkflow(request.Context(), currentPrincipal(request), id, body.InstanceID, body.Generation); err != nil {
		writeError(writer, err)
		return
	}
	writeJSON(writer, http.StatusOK, map[string]string{"status": "cancelled"})
}

func (server *Server) claim(writer http.ResponseWriter, request *http.Request) {
	var body hub.ClaimRequest
	if err := decodeJSON(writer, request, &body); err != nil {
		writeError(writer, err)
		return
	}
	claimed, err := server.service.Claim(request.Context(), currentPrincipal(request), body)
	if err != nil {
		writeError(writer, err)
		return
	}
	writeJSON(writer, http.StatusOK, claimed)
}

func (server *Server) start(writer http.ResponseWriter, request *http.Request) {
	var body hub.LeaseRequest
	if err := decodeJSON(writer, request, &body); err != nil {
		writeError(writer, err)
		return
	}
	result, err := server.service.Start(request.Context(), currentPrincipal(request), body)
	if err != nil {
		writeError(writer, err)
		return
	}
	writeJSON(writer, http.StatusOK, result)
}

func (server *Server) progress(writer http.ResponseWriter, request *http.Request) {
	var body hub.LeaseRequest
	if err := decodeJSON(writer, request, &body); err != nil {
		writeError(writer, err)
		return
	}
	result, err := server.service.Progress(request.Context(), currentPrincipal(request), body)
	if err != nil {
		writeError(writer, err)
		return
	}
	writeJSON(writer, http.StatusOK, result)
}

func (server *Server) renew(writer http.ResponseWriter, request *http.Request) {
	var body hub.LeaseRequest
	if err := decodeJSON(writer, request, &body); err != nil {
		writeError(writer, err)
		return
	}
	result, err := server.service.Renew(request.Context(), currentPrincipal(request), body)
	if err != nil {
		writeError(writer, err)
		return
	}
	writeJSON(writer, http.StatusOK, result)
}

func (server *Server) submit(writer http.ResponseWriter, request *http.Request) {
	var body hub.SubmitRequest
	if err := decodeJSON(writer, request, &body); err != nil {
		writeError(writer, err)
		return
	}
	resultID, err := server.service.Submit(request.Context(), currentPrincipal(request), body)
	if err != nil {
		writeError(writer, err)
		return
	}
	writeJSON(writer, http.StatusOK, map[string]model.ID{"result_id": resultID})
}

type subscriptionRequest struct {
	Operation  string   `json:"operation"`
	ProjectID  model.ID `json:"project_id"`
	InstanceID model.ID `json:"instance_id"`
	ID         model.ID `json:"subscription_id,omitempty"`
	Revision   int64    `json:"revision,omitempty"`
}

func (server *Server) subscription(writer http.ResponseWriter, request *http.Request) {
	var body subscriptionRequest
	if err := decodeJSON(writer, request, &body); err != nil {
		writeError(writer, err)
		return
	}
	switch body.Operation {
	case "subscribe", "renew", "unsubscribe":
	case "current":
		// Resolve by the authenticated binding only. No client-selected ID.
		if body.ID != "" || body.Revision != 0 {
			writeError(writer, errBadRequest)
			return
		}
	default:
		writeError(writer, hub.ErrForbidden)
		return
	}
	expected := postgres.Subscription{ID: body.ID, Revision: body.Revision, Target: string(body.InstanceID)}
	subscription, err := server.service.Subscribe(request.Context(), currentPrincipal(request), body.ProjectID, body.InstanceID, body.Operation, expected)
	if err != nil {
		writeError(writer, err)
		return
	}
	writeJSON(writer, http.StatusOK, subscription)
}

func (server *Server) uploadBlob(writer http.ResponseWriter, request *http.Request) {
	if request.ContentLength > hub.ArtifactLimit {
		writeError(writer, hub.ErrForbidden)
		return
	}
	request.Body = http.MaxBytesReader(writer, request.Body, hub.ArtifactLimit+1)
	mediaType := request.Header.Get("Content-Type")
	artifact, err := server.service.UploadArtifact(request.Context(), currentPrincipal(request), request.Body, mediaType, hub.ArtifactLimit)
	if err != nil {
		writeError(writer, err)
		return
	}
	writeJSON(writer, http.StatusCreated, artifact)
}

func (server *Server) readArtifact(writer http.ResponseWriter, request *http.Request) {
	id, err := pathID(request, "artifactID")
	if err != nil {
		writeError(writer, err)
		return
	}
	reader, artifact, err := server.service.ReadArtifact(request.Context(), currentPrincipal(request), id)
	if err != nil {
		writeError(writer, err)
		return
	}
	defer func() { _ = reader.Close() }()
	writer.Header().Set("Content-Type", artifact.MediaType)
	writer.Header().Set("ETag", `"`+artifact.Digest+`"`)
	writer.Header().Set("Content-Length", strconv.FormatInt(artifact.Size, 10))
	writer.WriteHeader(http.StatusOK)
	_, _ = io.Copy(writer, reader)
}

func (server *Server) getResult(writer http.ResponseWriter, request *http.Request) {
	id, err := pathID(request, "resultID")
	if err != nil {
		writeError(writer, err)
		return
	}
	record, err := server.service.GetResult(request.Context(), currentPrincipal(request), id)
	if err != nil {
		writeError(writer, err)
		return
	}
	writeJSON(writer, http.StatusOK, record)
}

func (server *Server) taskEvents(writer http.ResponseWriter, request *http.Request) {
	taskID, err := pathID(request, "taskID")
	if err != nil {
		writeError(writer, err)
		return
	}
	instanceID, err := model.ParseID(request.URL.Query().Get("instance_id"))
	if err != nil {
		writeError(writer, hub.ErrForbidden)
		return
	}
	generation, err := strconv.ParseInt(request.URL.Query().Get("instance_generation"), 10, 64)
	if err != nil || generation <= 0 {
		writeError(writer, hub.ErrForbidden)
		return
	}
	sequence := int64(0)
	lastEventID := request.Header.Get("Last-Event-ID")
	if lastEventID == "" {
		lastEventID = request.URL.Query().Get("after")
	}
	if lastEventID != "" {
		sequence, err = strconv.ParseInt(lastEventID, 10, 64)
		if err != nil || sequence < 0 {
			writeError(writer, hub.ErrForbidden)
			return
		}
	}
	writer.Header().Set("Content-Type", "text/event-stream")
	writer.Header().Set("Cache-Control", "no-cache")
	writer.Header().Set("X-Accel-Buffering", "no")
	flusher, ok := writer.(http.Flusher)
	if !ok {
		writeError(writer, errors.New("SSE streaming is unavailable"))
		return
	}
	for {
		page, err := server.service.Snapshot(request.Context(), currentPrincipal(request), taskID, instanceID, generation, sequence)
		if err != nil {
			return
		}
		for _, event := range page.Events {
			encoded, marshalErr := json.Marshal(event)
			if marshalErr != nil {
				return
			}
			if _, err := fmt.Fprintf(writer, "id: %d\nevent: loom\ndata: %s\n\n", event.Sequence, encoded); err != nil {
				return
			}
			sequence = event.Sequence
		}
		flusher.Flush()
		select {
		case <-request.Context().Done():
			return
		case <-time.After(time.Second):
		}
	}
}

func (server *Server) wakeups(writer http.ResponseWriter, request *http.Request) {
	authorization := request.Header.Get("Authorization")
	credential, hasCredential := strings.CutPrefix(authorization, "Bearer ")
	if !hasCredential || credential == "" {
		return
	}
	projectID, err := model.ParseID(request.URL.Query().Get("project_id"))
	if err != nil {
		writeError(writer, hub.ErrForbidden)
		return
	}
	instanceID, err := model.ParseID(request.URL.Query().Get("instance_id"))
	if err != nil {
		writeError(writer, hub.ErrForbidden)
		return
	}
	writer.Header().Set("Content-Type", "text/event-stream")
	writer.Header().Set("Cache-Control", "no-cache")
	writer.Header().Set("X-Accel-Buffering", "no")
	flusher, ok := writer.(http.Flusher)
	if !ok {
		writeError(writer, errors.New("SSE streaming is unavailable"))
		return
	}
	seen := map[model.ID]struct{}{}
	for {
		principal, err := server.service.Authenticate(request.Context(), credential)
		if err != nil {
			return
		}
		items, err := server.service.Wakeups(request.Context(), principal, projectID, instanceID)
		if err != nil {
			return
		}
		for _, workflow := range items {
			if _, exists := seen[workflow.ID]; exists {
				continue
			}
			encoded, marshalErr := json.Marshal(workflow)
			if marshalErr != nil {
				return
			}
			if _, err := fmt.Fprintf(writer, "event: task-ready\ndata: %s\n\n", encoded); err != nil {
				return
			}
			seen[workflow.ID] = struct{}{}
		}
		flusher.Flush()
		select {
		case <-request.Context().Done():
			return
		case <-time.After(500 * time.Millisecond):
		}
	}
}

func decodeJSON(writer http.ResponseWriter, request *http.Request, target any) error {
	request.Body = http.MaxBytesReader(writer, request.Body, jsonBodyLimit)
	decoder := json.NewDecoder(request.Body)
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(target); err != nil {
		return errBadRequest
	}
	var extra any
	if err := decoder.Decode(&extra); !errors.Is(err, io.EOF) {
		return errBadRequest
	}
	return nil
}

func pathID(request *http.Request, name string) (model.ID, error) {
	id, err := model.ParseID(request.PathValue(name))
	if err != nil {
		return "", hub.ErrNotFound
	}
	return id, nil
}

func writeJSON(writer http.ResponseWriter, status int, value any) {
	writer.Header().Set("Content-Type", "application/json")
	writer.WriteHeader(status)
	_ = json.NewEncoder(writer).Encode(value)
}

func writeError(writer http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, errBadRequest):
		writeJSON(writer, http.StatusBadRequest, map[string]string{"error": "bad_request"})
	case errors.Is(err, hub.ErrUnauthorized):
		writer.Header().Set("WWW-Authenticate", "Bearer")
		writeJSON(writer, http.StatusUnauthorized, map[string]string{"error": "unauthorized"})
	case errors.Is(err, hub.ErrForbidden):
		writeJSON(writer, http.StatusForbidden, map[string]string{"error": "forbidden"})
	case errors.Is(err, hub.ErrNotFound):
		writeJSON(writer, http.StatusNotFound, map[string]string{"error": "not_found"})
	case errors.Is(err, hub.ErrConflict):
		writeJSON(writer, http.StatusConflict, map[string]string{"error": "conflict"})
	default:
		writeJSON(writer, http.StatusInternalServerError, map[string]string{"error": "internal_error"})
	}
}
