// Command loom-cli contains the legacy local operator client and the HTTP worker.
package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	_ "github.com/jackc/pgx/v5/stdlib"
	"github.com/ningzio/agent-todo/loom/internal/blobstore"
	"github.com/ningzio/agent-todo/loom/internal/hub"
	"github.com/ningzio/agent-todo/loom/internal/transport/operator"
	"github.com/ningzio/agent-todo/loom/internal/worker"
	"github.com/ningzio/agent-todo/loom/model"
)

func main() {
	if len(os.Args) > 1 {
		switch os.Args[1] {
		case "worker":
			runWorker(os.Args[2:])
			return
		case "token-create":
			createToken(os.Args[2:])
			return
		}
	}
	runOperator(os.Args[1:])
}

func runOperator(arguments []string) {
	flags := flag.NewFlagSet("loom-cli", flag.ExitOnError)
	path := flags.String("socket", "", "authorized local operator socket")
	approval := flags.String("approval", "", "reference to a host-approved action")
	flags.Usage = func() {
		fmt.Fprintln(os.Stderr, "loom-cli -socket PATH [-approval REF] status|candidates|unblock|rework|cancel|revoke|reconcile")
	}
	_ = flags.Parse(arguments)
	if *path == "" || flags.NArg() != 1 {
		flags.Usage()
		os.Exit(2)
	}
	reply, err := operator.Call(*path, operator.Command{Action: flags.Arg(0), Approval: *approval})
	if err != nil {
		fmt.Fprintln(os.Stderr, "operator unavailable")
		os.Exit(1)
	}
	fmt.Println(reply.Message)
	if !reply.OK {
		os.Exit(1)
	}
}

func runWorker(arguments []string) {
	flags := flag.NewFlagSet("loom-cli worker", flag.ExitOnError)
	hubURL := flags.String("hub", "", "Loom hub HTTP URL")
	project := flags.String("project", "", "project UUID to subscribe to")
	name := flags.String("name", "loom-cli", "Agent Card name")
	capabilityList := flags.String("capabilities", "shell.exec", "comma-separated capability declarations")
	flags.Usage = func() {
		fmt.Fprintln(os.Stderr, "loom-cli worker -hub URL -project UUID [-name NAME] [-capabilities shell.exec,git.read]")
	}
	_ = flags.Parse(arguments)
	projectID, err := model.ParseID(*project)
	if err != nil || *hubURL == "" || flags.NArg() != 0 {
		flags.Usage()
		os.Exit(2)
	}
	pat := os.Getenv("LOOM_PAT")
	if pat == "" {
		fmt.Fprintln(os.Stderr, "worker PAT is required in LOOM_PAT")
		os.Exit(2)
	}
	instance, err := worker.New(worker.Config{HubURL: *hubURL, PAT: pat, ProjectID: projectID, Name: *name, Capabilities: splitValues(*capabilityList)})
	if err != nil {
		fmt.Fprintln(os.Stderr, "worker configuration is invalid")
		os.Exit(2)
	}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	if err := instance.Run(ctx); err != nil && !errors.Is(err, context.Canceled) {
		fmt.Fprintln(os.Stderr, "worker stopped after an execution error")
		os.Exit(1)
	}
}

func createToken(arguments []string) {
	flags := flag.NewFlagSet("loom-cli token-create", flag.ExitOnError)
	ownerText := flags.String("owner", "", "owner UUID")
	agentText := flags.String("agent", "", "agent UUID")
	scopeList := flags.String("scopes", "", "optional comma-separated API scopes")
	flags.Usage = func() {
		fmt.Fprintln(os.Stderr, "loom-cli token-create -owner UUID -agent UUID [-scopes workflow.create,task.claim]")
	}
	_ = flags.Parse(arguments)
	ownerID, ownerErr := model.ParseID(*ownerText)
	agentID, agentErr := model.ParseID(*agentText)
	if ownerErr != nil || agentErr != nil || flags.NArg() != 0 {
		flags.Usage()
		os.Exit(2)
	}
	dsn := os.Getenv("LOOM_DATABASE_URL")
	if strings.TrimSpace(dsn) == "" {
		fmt.Fprintln(os.Stderr, "LOOM_DATABASE_URL is required")
		os.Exit(2)
	}
	dataDirectory := os.Getenv("LOOM_DATA_DIR")
	if dataDirectory == "" {
		dataDirectory = "/var/lib/loom"
	}
	db, err := sql.Open("pgx", dsn)
	if err != nil {
		fmt.Fprintln(os.Stderr, "PostgreSQL connection could not be opened")
		os.Exit(1)
	}
	defer func() { _ = db.Close() }()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	blobs, err := blobstore.NewLocal(dataDirectory + "/blobs")
	if err != nil {
		fmt.Fprintln(os.Stderr, "Blob backend initialization failed")
		os.Exit(1)
	}
	service, err := hub.New(ctx, db, dataDirectory+"/audit", blobs)
	if err != nil {
		fmt.Fprintln(os.Stderr, "Loom hub initialization failed")
		os.Exit(1)
	}
	var scopes []string
	if *scopeList != "" {
		scopes = splitValues(*scopeList)
	}
	issued, err := service.IssuePAT(ctx, ownerID, agentID, scopes)
	if err != nil {
		fmt.Fprintln(os.Stderr, "PAT creation failed")
		os.Exit(1)
	}
	if err := json.NewEncoder(os.Stdout).Encode(issued); err != nil {
		log.Print("could not print one-time PAT response")
		os.Exit(1)
	}
}

func splitValues(value string) []string {
	parts := strings.Split(value, ",")
	result := make([]string, 0, len(parts))
	for _, part := range parts {
		if trimmed := strings.TrimSpace(part); trimmed != "" {
			result = append(result, trimmed)
		}
	}
	return result
}
