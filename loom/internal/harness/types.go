// Package harness defines the agent-session contract and the shared event model.
package harness

import (
	"context"
	"errors"
	"fmt"
	"time"
)

// EventType identifies a structured event emitted by a session driver.
type EventType string

const (
	EventSessionStarted    EventType = "session.started"
	EventSessionCompleted  EventType = "session.completed"
	EventSessionAborted    EventType = "session.aborted"
	EventTurnStarted       EventType = "turn.started"
	EventTurnCompleted     EventType = "turn.completed"
	EventTurnAborted       EventType = "turn.aborted"
	EventProgress          EventType = "progress"
	EventApprovalRequested EventType = "approval.requested"
	EventApprovalResolved  EventType = "approval.resolved"
)

// ApprovalKind names a provider approval surface without prescribing its UI.
type ApprovalKind string

const (
	ApprovalCommandExecution ApprovalKind = "command_execution"
	ApprovalFileChange       ApprovalKind = "file_change"
	ApprovalPermissions      ApprovalKind = "permissions"
	ApprovalUserInput        ApprovalKind = "user_input"
	ApprovalMCPElicitation   ApprovalKind = "mcp_elicitation"
	ApprovalACP              ApprovalKind = "acp_permission"
)

// SessionCapabilities describes steering and approval support explicitly.
// QueueNextTurnSteer describes an input deferred until the current turn ends.
// InterruptAndReprompt describes a cancel followed by a new prompt.
type SessionCapabilities struct {
	NativeSteer          bool           `json:"native_steer"`
	QueueNextTurnSteer   bool           `json:"queue_next_turn_steer"`
	InterruptAndReprompt bool           `json:"interrupt_and_reprompt"`
	ApprovalKinds        []ApprovalKind `json:"approval_kinds"`
}

// SupportsApproval reports whether the driver can surface the requested kind.
func (c SessionCapabilities) SupportsApproval(kind ApprovalKind) bool {
	for _, candidate := range c.ApprovalKinds {
		if candidate == kind {
			return true
		}
	}
	return false
}

// SessionConfig contains only per-session inputs. Environment construction is
// intentionally separate so callers have to select a child-process allowlist.
type SessionConfig struct {
	SessionID   string   `json:"session_id"`
	WorkingDir  string   `json:"working_dir,omitempty"`
	Environment []string `json:"environment,omitempty"`
}

// SteerDisposition records how an adapter handled a steer request.
type SteerDisposition string

const (
	SteerApplied   SteerDisposition = "applied"
	SteerQueued    SteerDisposition = "queued"
	SteerRestarted SteerDisposition = "restarted"
)

// SteerRequest carries user-authored input and an optional optimistic turn ID.
type SteerRequest struct {
	TurnID string `json:"turn_id,omitempty"`
	Input  string `json:"input"`
}

// SteerResult reports whether input was applied now, queued, or restarted.
type SteerResult struct {
	Disposition SteerDisposition `json:"disposition"`
	TurnID      string           `json:"turn_id,omitempty"`
}

// ApprovalDecision is the human-facing resolution sent back to a driver.
type ApprovalDecision struct {
	ApprovalID string `json:"approval_id"`
	Approved   bool   `json:"approved"`
	Reason     string `json:"reason,omitempty"`
}

// SessionDriver is the common lifecycle and control surface for agent CLIs.
// Implementations publish normalized events through Events and advertise any
// degraded steering behavior through Capabilities.
type SessionDriver interface {
	Capabilities() SessionCapabilities
	Start(context.Context, SessionConfig) error
	Events() <-chan Event
	Steer(context.Context, SteerRequest) (SteerResult, error)
	Interrupt(context.Context, string) error
	ResolveApproval(context.Context, ApprovalDecision) error
	Close(context.Context) error
}

// Event is the normalized session event envelope. A completed or aborted turn
// always includes Usage, even when its counters are unavailable.
type Event struct {
	ID         string               `json:"id,omitempty"`
	Sequence   uint64               `json:"sequence,omitempty"`
	SessionID  string               `json:"session_id"`
	TurnID     string               `json:"turn_id,omitempty"`
	Type       EventType            `json:"type"`
	OccurredAt time.Time            `json:"occurred_at"`
	Message    string               `json:"message,omitempty"`
	Progress   *Progress            `json:"progress,omitempty"`
	Approval   *ApprovalRequest     `json:"approval,omitempty"`
	Decision   *ApprovalDecision    `json:"decision,omitempty"`
	Usage      *TokenUsageBreakdown `json:"usage,omitempty"`
}

// Progress describes user-visible work without defining kernel state changes.
type Progress struct {
	Message string  `json:"message"`
	Current *uint64 `json:"current,omitempty"`
	Total   *uint64 `json:"total,omitempty"`
}

// ApprovalRequest contains the details needed to show and resolve a prompt.
type ApprovalRequest struct {
	ID      string       `json:"id"`
	Kind    ApprovalKind `json:"kind"`
	Title   string       `json:"title,omitempty"`
	Details string       `json:"details,omitempty"`
}

// Validate checks event shape and keeps missing token counters distinct from 0.
func (e Event) Validate() error {
	if e.SessionID == "" {
		return errors.New("session_id is required")
	}
	if e.OccurredAt.IsZero() {
		return errors.New("occurred_at is required")
	}

	switch e.Type {
	case EventSessionStarted, EventSessionCompleted:
		if e.TurnID != "" || e.Progress != nil || e.Approval != nil || e.Decision != nil || e.Usage != nil {
			return fmt.Errorf("%s has an incompatible payload", e.Type)
		}
	case EventSessionAborted:
		if e.TurnID != "" || e.Progress != nil || e.Approval != nil || e.Decision != nil || e.Usage != nil {
			return fmt.Errorf("%s has an incompatible payload", e.Type)
		}
	case EventTurnStarted:
		if e.TurnID == "" {
			return errors.New("turn_id is required for turn.started")
		}
		if e.Progress != nil || e.Approval != nil || e.Decision != nil || e.Usage != nil {
			return fmt.Errorf("%s has an incompatible payload", e.Type)
		}
	case EventTurnCompleted, EventTurnAborted:
		if e.TurnID == "" {
			return fmt.Errorf("turn_id is required for %s", e.Type)
		}
		if e.Usage == nil {
			return fmt.Errorf("usage must be explicit for %s", e.Type)
		}
		if err := e.Usage.Validate(); err != nil {
			return fmt.Errorf("invalid usage: %w", err)
		}
		if e.Progress != nil || e.Approval != nil || e.Decision != nil {
			return fmt.Errorf("%s has an incompatible payload", e.Type)
		}
	case EventProgress:
		if e.Progress == nil || e.Progress.Message == "" {
			return errors.New("progress message is required")
		}
		if e.Approval != nil || e.Decision != nil || e.Usage != nil {
			return fmt.Errorf("%s has an incompatible payload", e.Type)
		}
	case EventApprovalRequested:
		if e.Approval == nil || e.Approval.ID == "" || e.Approval.Kind == "" {
			return errors.New("approval id and kind are required")
		}
		if e.Decision != nil || e.Progress != nil || e.Usage != nil {
			return fmt.Errorf("%s has an incompatible payload", e.Type)
		}
	case EventApprovalResolved:
		if e.Decision == nil || e.Decision.ApprovalID == "" {
			return errors.New("approval decision id is required")
		}
		if e.Approval != nil || e.Progress != nil || e.Usage != nil {
			return fmt.Errorf("%s has an incompatible payload", e.Type)
		}
	default:
		return fmt.Errorf("unsupported event type %q", e.Type)
	}
	return nil
}

// TokenUsageTotals contains cumulative counters. Nil means the provider did not
// report that counter, while a non-nil pointer to zero is a reported zero.
type TokenUsageTotals struct {
	InputTokens       *uint64 `json:"input_tokens,omitempty"`
	OutputTokens      *uint64 `json:"output_tokens,omitempty"`
	CachedInputTokens *uint64 `json:"cached_input_tokens,omitempty"`
	ReasoningTokens   *uint64 `json:"reasoning_tokens,omitempty"`
	TotalTokens       *uint64 `json:"total_tokens,omitempty"`
}

// TokenUsageBreakdown stores turn deltas and the cumulative endpoints used to
// derive them. UsageComplete is serialized even when false.
type TokenUsageBreakdown struct {
	InputTokens       *uint64           `json:"input_tokens,omitempty"`
	OutputTokens      *uint64           `json:"output_tokens,omitempty"`
	CachedInputTokens *uint64           `json:"cached_input_tokens,omitempty"`
	ReasoningTokens   *uint64           `json:"reasoning_tokens,omitempty"`
	TotalTokens       *uint64           `json:"total_tokens,omitempty"`
	TurnStartTotal    *TokenUsageTotals `json:"turn_start_total,omitempty"`
	TurnEndTotal      *TokenUsageTotals `json:"turn_end_total,omitempty"`
	UsageComplete     bool              `json:"usage_complete"`
}

// UnknownTokenUsage explicitly marks unavailable accounting data.
func UnknownTokenUsage() *TokenUsageBreakdown {
	return &TokenUsageBreakdown{UsageComplete: false}
}

// DifferenceTokenUsage computes end-start counters without converting missing
// counters to zero. A decreasing cumulative counter is treated as an error.
func DifferenceTokenUsage(start, end *TokenUsageTotals) (*TokenUsageBreakdown, error) {
	usage := &TokenUsageBreakdown{
		TurnStartTotal: cloneTotals(start),
		TurnEndTotal:   cloneTotals(end),
	}
	if start == nil || end == nil {
		return usage, nil
	}

	complete := true
	for _, counter := range []struct {
		start *uint64
		end   *uint64
		out   **uint64
	}{
		{start.InputTokens, end.InputTokens, &usage.InputTokens},
		{start.OutputTokens, end.OutputTokens, &usage.OutputTokens},
		{start.CachedInputTokens, end.CachedInputTokens, &usage.CachedInputTokens},
		{start.ReasoningTokens, end.ReasoningTokens, &usage.ReasoningTokens},
		{start.TotalTokens, end.TotalTokens, &usage.TotalTokens},
	} {
		if counter.start == nil || counter.end == nil {
			complete = false
			continue
		}
		if *counter.end < *counter.start {
			return nil, fmt.Errorf("cumulative token counter decreased from %d to %d", *counter.start, *counter.end)
		}
		delta := *counter.end - *counter.start
		*counter.out = &delta
	}
	usage.UsageComplete = complete
	return usage, nil
}

// Validate ensures complete usage has every supported counter present.
func (u TokenUsageBreakdown) Validate() error {
	if u.UsageComplete && (u.InputTokens == nil || u.OutputTokens == nil || u.CachedInputTokens == nil || u.ReasoningTokens == nil || u.TotalTokens == nil) {
		return errors.New("usage_complete requires every token counter")
	}
	return nil
}

func cloneTotals(in *TokenUsageTotals) *TokenUsageTotals {
	if in == nil {
		return nil
	}
	return &TokenUsageTotals{
		InputTokens:       cloneCount(in.InputTokens),
		OutputTokens:      cloneCount(in.OutputTokens),
		CachedInputTokens: cloneCount(in.CachedInputTokens),
		ReasoningTokens:   cloneCount(in.ReasoningTokens),
		TotalTokens:       cloneCount(in.TotalTokens),
	}
}

func cloneCount(in *uint64) *uint64 {
	if in == nil {
		return nil
	}
	value := *in
	return &value
}
