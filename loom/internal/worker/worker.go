package worker

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/exec"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/ningzio/agent-todo/loom/internal/hub"
	"github.com/ningzio/agent-todo/loom/model"
)

type Config struct {
	HubURL       string
	PAT          string
	ProjectID    model.ID
	Name         string
	Capabilities []string
	Heartbeat    time.Duration
	RetryDelay   time.Duration
	OnReady      func(hub.AgentInstance)
}

type Worker struct {
	client       *Client
	config       Config
	mu           sync.Mutex
	instance     hub.AgentInstance
	subscription subscriptionState
}

const leaseRenewInterval = 20 * time.Second

type subscriptionState struct {
	ID       model.ID  `json:"subscription_id"`
	Revision int64     `json:"revision"`
	Status   string    `json:"status"`
	Target   string    `json:"target"`
	Expires  time.Time `json:"expires_at"`
}

func New(config Config) (*Worker, error) {
	if config.Name == "" {
		config.Name = "loom-cli"
	}
	if config.Heartbeat <= 0 {
		config.Heartbeat = 15 * time.Second
	}
	if config.RetryDelay <= 0 {
		config.RetryDelay = time.Second
	}
	if _, err := model.ParseID(string(config.ProjectID)); err != nil || len(config.Capabilities) == 0 {
		return nil, errors.New("project and at least one capability are required")
	}
	client, err := NewClient(config.HubURL, config.PAT)
	if err != nil {
		return nil, err
	}
	return &Worker{client: client, config: config}, nil
}

func (worker *Worker) Run(ctx context.Context) error {
	capabilities := make(map[string]bool, len(worker.config.Capabilities))
	for _, capability := range worker.config.Capabilities {
		if strings.TrimSpace(capability) == "" {
			return errors.New("capability name is empty")
		}
		capabilities[capability] = true
	}
	skills := append([]string(nil), worker.config.Capabilities...)
	sort.Strings(skills)
	var instance hub.AgentInstance
	if err := worker.client.JSON(ctx, http.MethodPost, "/v1/agents/register", hub.AgentCard{Name: worker.config.Name, Skills: skills, Capabilities: capabilities, SlotCapacity: 1}, &instance); err != nil {
		return err
	}
	worker.mu.Lock()
	worker.instance = instance
	worker.mu.Unlock()
	defer worker.deregister()
	sub, err := worker.requestSubscription(ctx, instance.ID, "subscribe", subscriptionState{})
	if err != nil {
		return err
	}
	worker.mu.Lock()
	worker.subscription = sub
	worker.mu.Unlock()
	if worker.config.OnReady != nil {
		worker.config.OnReady(instance)
	}
	go worker.keepAlive(ctx)
	for ctx.Err() == nil {
		err := worker.client.Wakeups(ctx, string(worker.config.ProjectID), string(instance.ID), func(raw json.RawMessage) error {
			var workflow hub.Workflow
			if err := json.Unmarshal(raw, &workflow); err != nil {
				return fmt.Errorf("decode wake-up: %w", err)
			}
			return worker.process(ctx, workflow)
		})
		if ctx.Err() != nil {
			return nil
		}
		if err != nil {
			if waitErr := wait(ctx, worker.config.RetryDelay); waitErr != nil {
				return nil
			}
		}
	}
	return nil
}

func (worker *Worker) keepAlive(ctx context.Context) {
	ticker := time.NewTicker(worker.config.Heartbeat)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			worker.mu.Lock()
			instance, sub := worker.instance, worker.subscription
			worker.mu.Unlock()
			_ = worker.client.JSON(ctx, http.MethodPost, "/v1/agents/heartbeat", map[string]any{"instance_id": instance.ID, "instance_generation": instance.Generation}, nil)
			renewed, err := worker.renewSubscription(ctx, instance.ID, sub)
			if err != nil {
				if ctx.Err() != nil {
					return
				}
				log.Printf("loom worker subscription recovery failed, will retry: %v", err)
				continue
			}
			worker.mu.Lock()
			worker.subscription = renewed
			worker.mu.Unlock()
		}
	}
}

func (worker *Worker) requestSubscription(ctx context.Context, instance model.ID, operation string, expected subscriptionState) (subscriptionState, error) {
	body := map[string]any{"operation": operation, "project_id": worker.config.ProjectID, "instance_id": instance}
	if expected.ID != "" {
		body["subscription_id"], body["revision"] = expected.ID, expected.Revision
	}
	var sub subscriptionState
	if err := worker.client.JSON(ctx, http.MethodPost, "/v1/subscriptions", body, &sub); err != nil {
		return subscriptionState{}, err
	}
	if sub.ID == "" || sub.Revision < 1 || sub.Target != string(instance) {
		return subscriptionState{}, errors.New("hub returned an invalid subscription binding")
	}
	return sub, nil
}

func (worker *Worker) renewSubscription(ctx context.Context, instance model.ID, sub subscriptionState) (subscriptionState, error) {
	renewed, err := worker.requestSubscription(ctx, instance, "renew", sub)
	if err == nil || ctx.Err() != nil {
		return renewed, err
	}
	log.Printf("loom worker subscription renewal failed, checking current binding before resubscribe: %v", err)

	// The renewal or a previous replacement may have committed before its
	// reply was lost. Read the authenticated route once per heartbeat. Never
	// guess a revision or replace a newer live subscription.
	current, lookupErr := worker.requestSubscription(ctx, instance, "current", subscriptionState{})
	if lookupErr == nil {
		switch current.Status {
		case "active":
			if current.Revision > sub.Revision {
				return current, nil
			}
		case "expired":
			sub = current
		default:
			return subscriptionState{}, errors.New("subscription is no longer renewable")
		}
	}
	return worker.requestSubscription(ctx, instance, "subscribe", sub)
}

func (worker *Worker) deregister() {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	worker.mu.Lock()
	instance := worker.instance
	worker.mu.Unlock()
	_ = worker.client.JSON(ctx, http.MethodPost, "/v1/agents/deregister", map[string]any{"instance_id": instance.ID, "instance_generation": instance.Generation}, nil)
}

func (worker *Worker) process(ctx context.Context, workflow hub.Workflow) error {
	worker.mu.Lock()
	instance := worker.instance
	worker.mu.Unlock()
	claimRequest := hub.ClaimRequest{WorkflowID: workflow.ID, TaskID: workflow.FinalTaskID, InstanceID: instance.ID, Generation: instance.Generation}
	var task hub.ClaimedTask
	if err := worker.client.JSON(ctx, http.MethodPost, "/v1/tasks/claim", claimRequest, &task); err != nil {
		return err
	}
	leaseRequest := hub.LeaseRequest{LeaseID: task.LeaseID, IdempotencyKey: "start/" + string(task.AttemptID)}
	if err := worker.client.JSON(ctx, http.MethodPost, "/v1/tasks/start", leaseRequest, nil); err != nil {
		return err
	}
	if err := worker.client.JSON(ctx, http.MethodPost, "/v1/tasks/progress", hub.LeaseRequest{
		LeaseID: task.LeaseID, IdempotencyKey: "progress/" + string(task.AttemptID) + "/1", Sequence: 1,
	}, nil); err != nil {
		return err
	}
	contextJSON, err := json.Marshal(map[string]any{
		"workflow_id": task.WorkflowID, "project_id": task.ProjectID, "task_id": task.TaskID,
		"generation": task.Generation, "definition_revision": task.Definition, "lease_id": task.LeaseID,
		"attempt_id": task.AttemptID, "fence": task.Fence,
	})
	if err != nil {
		return err
	}
	commandContext, cancel := context.WithCancel(ctx)
	defer cancel()
	command := exec.CommandContext(commandContext, task.Brief.Command[0], task.Brief.Command[1:]...)
	command.Env = mergeEnvironment(os.Environ(), task.Brief.Environment, map[string]string{
		"LOOM_WORKFLOW_ID": string(task.WorkflowID), "LOOM_PROJECT_ID": string(task.ProjectID),
		"LOOM_TASK_ID": string(task.TaskID), "LOOM_GENERATION": fmt.Sprint(task.Generation),
		"LOOM_LEASE_ID": string(task.LeaseID), "LOOM_ATTEMPT_ID": string(task.AttemptID),
		"LOOM_FENCE": fmt.Sprint(task.Fence), "LOOM_TASK_CONTEXT": string(contextJSON),
	})
	stdout := &boundedBuffer{limit: hub.ArtifactLimit}
	stderr := &boundedBuffer{limit: 1 << 20}
	command.Stdout, command.Stderr = stdout, stderr
	if err := worker.runCommand(commandContext, cancel, command, task); err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		return err
	}
	if stdout.exceeded {
		return errors.New("task stdout exceeded artifact size limit")
	}
	if stdout.Len() == 0 {
		return worker.submitResult(ctx, task, nil)
	}
	var uploaded hub.ArtifactUpload
	if err := worker.client.Upload(ctx, "text/plain; charset=utf-8", stdout.Bytes(), &uploaded); err != nil {
		return err
	}
	reference := hub.ArtifactReference{ID: uploaded.ID, Role: "stdout", Digest: uploaded.Object.Digest, Size: uploaded.Object.Size, MediaType: uploaded.Object.MediaType}
	return worker.submitResult(ctx, task, []hub.ArtifactReference{reference})
}

func (worker *Worker) runCommand(ctx context.Context, cancel context.CancelFunc, command *exec.Cmd, task hub.ClaimedTask) error {
	completed := make(chan error, 1)
	go func() { completed <- command.Run() }()
	defer cancel()
	ticker := time.NewTicker(leaseRenewInterval)
	defer ticker.Stop()
	sequence := int64(1)
	for {
		select {
		case err := <-completed:
			if err != nil {
				return errors.New("task command failed")
			}
			return nil
		case <-ctx.Done():
			cancel()
			if commandErr := <-completed; commandErr != nil && ctx.Err() == nil {
				return fmt.Errorf("task command failed while stopping: %w", commandErr)
			}
			return ctx.Err()
		case <-ticker.C:
			sequence++
			renewal, stop := context.WithTimeout(ctx, 15*time.Second)
			progressErr := worker.client.JSON(renewal, http.MethodPost, "/v1/tasks/progress", hub.LeaseRequest{
				LeaseID: task.LeaseID, IdempotencyKey: fmt.Sprintf("progress/%s/%d", task.AttemptID, sequence), Sequence: sequence,
			}, nil)
			if progressErr == nil {
				progressErr = worker.client.JSON(renewal, http.MethodPost, "/v1/tasks/renew", hub.LeaseRequest{
					LeaseID: task.LeaseID, IdempotencyKey: fmt.Sprintf("renew/%s/%d", task.AttemptID, sequence), TTLSeconds: 60,
				}, nil)
			}
			stop()
			if progressErr != nil {
				cancel()
				if commandErr := <-completed; commandErr != nil && ctx.Err() == nil {
					return fmt.Errorf("task command failed while stopping: %w", commandErr)
				}
				return fmt.Errorf("task lease renewal failed: %w", progressErr)
			}
		}
	}
}

func (worker *Worker) submitResult(ctx context.Context, task hub.ClaimedTask, artifacts []hub.ArtifactReference) error {
	resultID, err := model.NewID()
	if err != nil {
		return err
	}
	var response struct {
		ResultID model.ID `json:"result_id"`
	}
	return worker.client.JSON(ctx, http.MethodPost, "/v1/tasks/submit", hub.SubmitRequest{
		LeaseID: task.LeaseID, ResultID: resultID, IdempotencyKey: "submit/" + string(task.AttemptID), ExitCode: 0,
		Artifacts: artifacts,
	}, &response)
}

type boundedBuffer struct {
	bytes.Buffer
	limit    int
	exceeded bool
}

func (buffer *boundedBuffer) Write(value []byte) (int, error) {
	remaining := buffer.limit - buffer.Len()
	if len(value) > remaining {
		buffer.exceeded = true
		if remaining > 0 {
			_, _ = buffer.Buffer.Write(value[:remaining])
		}
		return len(value), nil
	}
	return buffer.Buffer.Write(value)
}

func mergeEnvironment(base []string, supplied ...map[string]string) []string {
	values := make(map[string]string, len(base))
	for _, item := range base {
		key, value, found := strings.Cut(item, "=")
		if found && !blockedTaskEnvironmentKey(key) {
			values[key] = value
		}
	}
	for _, group := range supplied {
		for key, value := range group {
			if blockedTaskEnvironmentKey(key) {
				continue
			}
			values[key] = value
		}
	}
	keys := make([]string, 0, len(values))
	for key := range values {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	output := make([]string, 0, len(keys))
	for _, key := range keys {
		output = append(output, key+"="+values[key])
	}
	return output
}

func blockedTaskEnvironmentKey(key string) bool {
	switch key {
	case "LOOM_PAT", "LOOM_DATABASE_URL", "LOOM_DATA_DIR":
		return true
	default:
		return false
	}
}
