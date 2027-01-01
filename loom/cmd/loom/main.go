// Command loom runs the single-node HTTP hub.
package main

import (
	"context"
	"database/sql"
	"errors"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	_ "github.com/jackc/pgx/v5/stdlib"
	"github.com/ningzio/agent-todo/loom/internal/blobstore"
	"github.com/ningzio/agent-todo/loom/internal/hub"
	"github.com/ningzio/agent-todo/loom/internal/transport/httpapi"
)

func main() {
	dsn := os.Getenv("LOOM_DATABASE_URL")
	if strings.TrimSpace(dsn) == "" {
		log.Print("LOOM_DATABASE_URL is required")
		os.Exit(2)
	}
	address := os.Getenv("LOOM_LISTEN_ADDR")
	if address == "" {
		address = ":8080"
	}
	dataDirectory := os.Getenv("LOOM_DATA_DIR")
	if dataDirectory == "" {
		dataDirectory = "/var/lib/loom"
	}
	db, err := sql.Open("pgx", dsn)
	if err != nil {
		log.Print("open PostgreSQL pool failed")
		os.Exit(1)
	}
	db.SetMaxOpenConns(32)
	db.SetMaxIdleConns(8)
	db.SetConnMaxIdleTime(5 * time.Minute)
	startup, cancelStartup := context.WithTimeout(context.Background(), 30*time.Second)
	if err := db.PingContext(startup); err != nil {
		cancelStartup()
		_ = db.Close()
		log.Print("PostgreSQL is unavailable")
		os.Exit(1)
	}
	blob, err := blobstore.NewLocal(dataDirectory + "/blobs")
	if err != nil {
		cancelStartup()
		_ = db.Close()
		log.Print("local Blob backend initialization failed")
		os.Exit(1)
	}
	service, err := hub.New(startup, db, dataDirectory+"/audit", blob)
	cancelStartup()
	if err != nil {
		_ = db.Close()
		log.Print("Loom hub initialization failed")
		os.Exit(1)
	}
	listener, err := net.Listen("tcp", address)
	if err != nil {
		_ = db.Close()
		log.Print("loom hub listener could not start")
		os.Exit(1)
	}
	handlerContext, cancelHandlers := context.WithCancel(context.Background())
	defer cancelHandlers()
	server := &http.Server{
		Handler: cancelSSEHandlersOnShutdown(httpapi.New(service), handlerContext), ReadHeaderTimeout: 5 * time.Second, IdleTimeout: 90 * time.Second,
	}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	log.Printf("loom hub listening on %s", address)
	if err := serveUntilStopped(ctx, listener, server, cancelHandlers, 10*time.Second); err != nil {
		log.Print("loom hub HTTP server stopped")
	}
	if err := db.Close(); err != nil {
		log.Print("PostgreSQL pool close failed")
	}
}

func serveUntilStopped(ctx context.Context, listener net.Listener, server *http.Server, cancelSSE context.CancelFunc, shutdownTimeout time.Duration) error {
	serveErrors := make(chan error, 1)
	go func() { serveErrors <- server.Serve(listener) }()
	var serveErr error
	select {
	case <-ctx.Done():
	case serveErr = <-serveErrors:
	}
	cancelSSE()
	shutdown, cancelShutdown := context.WithTimeout(context.Background(), shutdownTimeout)
	defer cancelShutdown()
	if err := server.Shutdown(shutdown); err != nil {
		log.Print("loom hub graceful shutdown timed out")
		_ = server.Close()
		return err
	}
	if serveErr != nil && !errors.Is(serveErr, http.ErrServerClosed) {
		return serveErr
	}
	return nil
}

func cancelSSEHandlersOnShutdown(handler http.Handler, shutdownContext context.Context) http.Handler {
	return http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		if !isSSEStreamRequest(request) {
			handler.ServeHTTP(writer, request)
			return
		}
		ctx, cancel := context.WithCancel(request.Context())
		stopShutdown := context.AfterFunc(shutdownContext, cancel)
		defer func() {
			stopShutdown()
			cancel()
		}()
		handler.ServeHTTP(writer, request.WithContext(ctx))
	})
}

func isSSEStreamRequest(request *http.Request) bool {
	if request.Method != http.MethodGet {
		return false
	}
	path := strings.Trim(request.URL.Path, "/")
	if path == "v1/agents/wakeups" {
		return true
	}
	parts := strings.Split(path, "/")
	return len(parts) == 4 && parts[0] == "v1" && parts[1] == "tasks" && parts[2] != "" && parts[3] == "events"
}
