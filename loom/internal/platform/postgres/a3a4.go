package postgres

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/ningzio/agent-todo/loom/internal/agent"
	"github.com/ningzio/agent-todo/loom/model"
)

const (
	permissionTaskClaim    = "task.claim"
	permissionTaskStart    = "task.start"
	permissionTaskProgress = "task.progress"
	permissionTaskRenew    = "task.renew"
	permissionTaskSubmit   = "task.submit"
	permissionTaskEffect   = "task.effect"
	rootStreamID           = "root"
)

// A3A4Store provides local credential and grant barriers over the existing
// PostgreSQL contract tables. It never receives credential material.
type A3A4Store struct {
	Supervisor Supervisor
	Recovery   RecoveryAuthority
	db         *sql.DB
	journal    *AuditJournal
	// Test probe at the host boundary and at the last lock before commit.
	observe         func(string, []string)
	observeDeadline func(string, time.Time, []string)
}

func (store *A3A4Store) checkpointDeadline(point string, deadline time.Time, trace []string) {
	if store.observeDeadline != nil {
		store.observeDeadline(point, deadline, append([]string(nil), trace...))
	}
	store.checkpoint(point, trace)
}

func (store *A3A4Store) checkpoint(point string, trace []string) {
	if store.observe != nil {
		store.observe(point, append([]string(nil), trace...))
	}
}

// NewA3A4Store creates the local A3/A4 store boundary.
func NewA3A4Store(db *sql.DB, journal *AuditJournal) (*A3A4Store, error) {
	if db == nil || journal == nil {
		return nil, errors.New("PostgreSQL and independent audit journal required")
	}
	return &A3A4Store{db: db, journal: journal}, nil
}

// OperationError carries a registered error code and the lock trace completed
// before the operation returned. A failed operation never contains a success
// response or a lease identifier.
type OperationError struct {
	Code      model.ErrorCode
	LockTrace []string
}

func (err *OperationError) Error() string {
	if err == nil {
		return ""
	}
	return string(err.Code)
}

// ErrorCode returns the registered application code in an operation error.
func ErrorCode(err error) (model.ErrorCode, bool) {
	var operationError *OperationError
	if !errors.As(err, &operationError) || operationError == nil {
		return "", false
	}
	return operationError.Code, true
}

func operationError(code model.ErrorCode, trace []string) error {
	return &OperationError{Code: code, LockTrace: append([]string(nil), trace...)}
}

// A3A4Actor is a trusted, non-secret request snapshot supplied by the host.
// OuterScopes is an already verified ceiling. No credential material is stored.
type A3A4Actor struct {
	OnlineVerifiedAt     time.Time // Trusted host observation, zero on failure or unknown.
	OwnerID              model.ID
	AgentID              model.ID
	CredentialID         model.ID
	GrantID              model.ID
	ProjectID            model.ID
	WorkflowID           model.ID `json:",omitempty"`
	TaskID               model.ID
	InstanceID           model.ID
	InstanceGeneration   int64
	SessionKey           string
	WorkflowGrantID      model.ID `json:",omitempty"`
	WorkflowGrantVersion int64
	RecoveryEpoch        string
	CredentialVersion    int64
	GrantVersion         int64
	SessionVersion       int64
	OuterScopes          []string
}

// GrantSpec defines the project or Workflow grant created from a missing row.
type GrantSpec struct {
	OwnerID       model.ID
	GrantID       model.ID
	ProjectID     model.ID
	WorkflowID    model.ID `json:",omitempty"`
	AgentID       model.ID
	Actions       []string
	ActorID       model.ID
	RecoveryEpoch string
}

// GrantState reports the monotonic authorization generation and version.
type GrantState struct {
	GrantID    model.ID
	Generation int64
	Version    int64
	Status     string
	Guard      int64
	LockTrace  []string
}

// CredentialSpec creates or narrows a local credential ceiling. SubjectKey is
// a stable agent binding such as "agent/<uuid>" and contains no secret.
type CredentialSpec struct {
	OAuth           bool
	OwnerID         model.ID
	CredentialID    model.ID
	SubjectKey      string
	Scopes          []string
	Status          string
	ExpectedVersion int64
	ActorID         model.ID
	RecoveryEpoch   string
}

// SessionPermissionSpec sets one task/session permission ceiling.
type SessionPermissionSpec struct {
	OwnerID            model.ID
	TaskID             model.ID
	SessionKey         string
	AgentID            model.ID
	InstanceID         model.ID
	InstanceGeneration int64
	Scopes             []string
	Status             string
	ExpectedVersion    int64
	ActorID            model.ID
	RecoveryEpoch      string
}

type authSnapshot struct {
	ProjectID            model.ID `json:"project_id"`
	WorkflowID           model.ID `json:"workflow_id"`
	AgentID              model.ID `json:"agent_id"`
	SessionKey           string   `json:"session_key"`
	WorkflowGrantID      model.ID `json:"workflow_grant_id,omitempty"`
	WorkflowGrantVersion int64    `json:"workflow_grant_version,omitempty"`
	RecoveryEpoch        string   `json:"recovery_epoch"`
	CredentialID         model.ID `json:"credential_id"`
	GrantID              model.ID `json:"grant_id"`
	TaskID               model.ID `json:"task_id"`
	InstanceID           model.ID `json:"instance_id"`
	InstanceGeneration   int64    `json:"instance_generation"`
	CredentialVersion    int64    `json:"credential_version"`
	GrantVersion         int64    `json:"grant_version"`
	SessionVersion       int64    `json:"session_version"`
	GrantBindingKey      string   `json:"grant_binding_key"`
	InstanceBindingKey   string   `json:"instance_binding_key"`
	Scopes               []string `json:"scopes"`
}

type grantRow struct {
	projectID  model.ID
	workflowID sql.NullString
	subjectKey string
	scopeKey   string
	generation int64
	version    int64
	status     string
}

func projectScope(project model.ID) string { return "project/" + string(project) }
func workflowScope(project, workflow model.ID) string {
	return projectScope(project) + "/workflow/" + string(workflow)
}

func subjectKey(agentID model.ID) string { return "agent/" + string(agentID) }

func grantGuardKey(subject, scope string) string {
	return "grant/" + hex.EncodeToString([]byte(subject)) + "/" + hex.EncodeToString([]byte(scope))
}

func credentialGuardKey(credentialID model.ID) string { return "credential/" + string(credentialID) }

func sessionGuardKey(taskID model.ID, sessionKey string) string {
	return "task-session/" + string(taskID) + "/" + hex.EncodeToString([]byte(sessionKey))
}

func instanceBindingKey(instanceID model.ID, generation int64) string {
	return fmt.Sprintf("instance/%s/%d", instanceID, generation)
}

func grantBindingKey(grantID model.ID, scopeKey string) string {
	return string(grantID) + "/" + hex.EncodeToString([]byte(scopeKey))
}

func (actor A3A4Actor) validate() error {
	for name, value := range map[string]model.ID{
		"owner": actor.OwnerID, "agent": actor.AgentID, "credential": actor.CredentialID,
		"grant": actor.GrantID, "project": actor.ProjectID, "workflow": actor.WorkflowID,
		"task": actor.TaskID, "instance": actor.InstanceID,
	} {
		if _, err := model.ParseID(string(value)); err != nil {
			return fmt.Errorf("%s ID is invalid", name)
		}
	}
	if actor.InstanceGeneration <= 0 || actor.CredentialVersion <= 0 || actor.GrantVersion <= 0 || actor.SessionVersion <= 0 {
		return errors.New("authorization generations and versions must be positive")
	}
	if actor.SessionKey == "" || actor.RecoveryEpoch == "" {
		return errors.New("session, grant scope and recovery epoch are required")
	}
	if _, err := normalizedScopes(actor.OuterScopes); err != nil {
		return err
	}
	return nil
}

func normalizedScopes(scopes []string) ([]string, error) {
	if len(scopes) == 0 {
		return nil, errors.New("scope ceiling must not be empty")
	}
	copyOfScopes := append([]string(nil), scopes...)
	for _, scope := range copyOfScopes {
		if strings.TrimSpace(scope) == "" || strings.TrimSpace(scope) != scope {
			return nil, errors.New("scope ceiling contains an invalid entry")
		}
	}
	sort.Strings(copyOfScopes)
	for index := 1; index < len(copyOfScopes); index++ {
		if copyOfScopes[index] == copyOfScopes[index-1] {
			return nil, errors.New("scope ceiling contains a duplicate entry")
		}
	}
	return copyOfScopes, nil
}

func decodeScopes(raw []byte) ([]string, error) {
	var scopes []string
	if err := json.Unmarshal(raw, &scopes); err != nil {
		return nil, err
	}
	return normalizedScopes(scopes)
}

func intersectScopes(sets ...[]string) []string {
	if len(sets) == 0 {
		return nil
	}
	intersection := make(map[string]struct{}, len(sets[0]))
	for _, scope := range sets[0] {
		intersection[scope] = struct{}{}
	}
	for _, scopes := range sets[1:] {
		present := make(map[string]struct{}, len(scopes))
		for _, scope := range scopes {
			present[scope] = struct{}{}
		}
		for scope := range intersection {
			if _, exists := present[scope]; !exists {
				delete(intersection, scope)
			}
		}
	}
	result := make([]string, 0, len(intersection))
	for scope := range intersection {
		result = append(result, scope)
	}
	sort.Strings(result)
	return result
}

func scopeContains(scopes []string, required string) bool {
	index := sort.SearchStrings(scopes, required)
	return index < len(scopes) && scopes[index] == required
}

func (store *A3A4Store) preflight(actor A3A4Actor, action string) error {
	if err := actor.validate(); err != nil {
		return operationError(model.ErrorInvalidArgument, nil)
	}
	outerScopes, err := normalizedScopes(actor.OuterScopes)
	if err != nil || !scopeContains(outerScopes, action) {
		return operationError(model.ErrorPermissionDenied, nil)
	}
	return store.journal.checkAuthority(actor)
}

func (actor A3A4Actor) guardKeys() []string {
	return []string{
		credentialGuardKey(actor.CredentialID),
		grantGuardKey(subjectKey(actor.AgentID), projectScope(actor.ProjectID)),
		grantGuardKey(subjectKey(actor.AgentID), workflowScope(actor.ProjectID, actor.WorkflowID)),
		sessionGuardKey(actor.TaskID, actor.SessionKey),
	}
}

func lockActor(ctx context.Context, tx *sql.Tx, actor A3A4Actor, trace *[]string) error {
	keys := actor.guardKeys()
	versions := map[string]int64{keys[0]: actor.CredentialVersion, keys[1]: actor.GrantVersion, keys[2]: actor.WorkflowGrantVersion, keys[3]: actor.SessionVersion}
	return lockGuards(ctx, tx, actor.OwnerID, keys, versions, trace)
}

// An exclusive writer initializes or advances one binding. Shared readers
// require every applicable guard to have the expected nonzero version.
func lockGuards(ctx context.Context, tx *sql.Tx, ownerID model.ID, keys []string, expected map[string]int64, trace *[]string) error {
	ordered := append([]string(nil), keys...)
	sort.Strings(ordered)
	for _, key := range ordered {
		if _, err := tx.ExecContext(ctx, `INSERT INTO auth_guards (owner_id, auth_scope_key)
VALUES ($1, $2) ON CONFLICT (owner_id, auth_scope_key) DO NOTHING`, ownerID, key); err != nil {
			return fmt.Errorf("initialize authorization guard: %w", err)
		}
		var generation int64
		lock := "FOR SHARE"
		if expected == nil {
			lock = "FOR UPDATE"
		}
		query := "SELECT generation FROM auth_guards WHERE owner_id = $1 AND auth_scope_key = $2 " + lock
		if err := tx.QueryRowContext(ctx, query, ownerID, key).Scan(&generation); err != nil {
			return fmt.Errorf("lock authorization guard: %w", err)
		}
		*trace = append(*trace, "authorization_guard/"+key)
		if expected != nil && generation != expected[key] {
			if generation == 0 {
				return operationError(model.ErrorPermissionDenied, *trace)
			}
			return operationError(model.ErrorAuthorizationChanged, *trace)
		}
	}
	return nil
}

func bumpAuthorizationGuard(ctx context.Context, tx *sql.Tx, ownerID model.ID, key string, expected int64) (int64, error) {
	var generation int64
	if err := tx.QueryRowContext(ctx, `UPDATE auth_guards
SET generation = generation + 1, updated_at = now()
WHERE owner_id = $1 AND auth_scope_key = $2 AND generation=$3 RETURNING generation`, ownerID, key, expected).Scan(&generation); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return 0, operationError(model.ErrorAuthorizationChanged, nil)
		}
		return 0, fmt.Errorf("bump authorization guard generation: %w", err)
	}
	return generation, nil
}

func (store *A3A4Store) authorize(ctx context.Context, tx *sql.Tx, actor A3A4Actor, action string) (authSnapshot, error) {
	var frozen bool
	if err := tx.QueryRowContext(ctx, "SELECT EXISTS(SELECT FROM owner_freezes WHERE owner_id=$1)", actor.OwnerID).Scan(&frozen); err != nil {
		return authSnapshot{}, err
	}
	if frozen {
		return authSnapshot{}, operationError(model.ErrorBlocked, nil)
	}
	var credentialSubject, credentialStatus string
	var credentialVersion int64
	var credentialRaw []byte
	var current bool
	err := tx.QueryRowContext(ctx, `SELECT subject_key, scopes, version, status, expires_at IS NULL OR expires_at>clock_timestamp()
FROM credential_ceilings WHERE owner_id = $1 AND credential_id = $2`, actor.OwnerID, actor.CredentialID).
		Scan(&credentialSubject, &credentialRaw, &credentialVersion, &credentialStatus, &current)
	if errors.Is(err, sql.ErrNoRows) {
		return authSnapshot{}, operationError(model.ErrorPermissionDenied, nil)
	}
	if err != nil {
		return authSnapshot{}, fmt.Errorf("read credential ceiling: %w", err)
	}
	if credentialSubject != subjectKey(actor.AgentID) || credentialVersion != actor.CredentialVersion || credentialStatus != "active" || !current {
		return authSnapshot{}, operationError(model.ErrorAuthorizationChanged, nil)
	}
	credentialScopes, err := decodeScopes(credentialRaw)
	if err != nil {
		return authSnapshot{}, fmt.Errorf("decode credential ceiling: %w", err)
	}

	var grant grantRow
	var grantActionsRaw []byte
	err = tx.QueryRowContext(ctx, `SELECT project_id, workflow_id, subject_key, scope_key, actions, generation, version, status
FROM grants WHERE owner_id = $1 AND grant_id = $2`, actor.OwnerID, actor.GrantID).
		Scan(&grant.projectID, &grant.workflowID, &grant.subjectKey, &grant.scopeKey, &grantActionsRaw, &grant.generation, &grant.version, &grant.status)
	if errors.Is(err, sql.ErrNoRows) {
		return authSnapshot{}, operationError(model.ErrorPermissionDenied, nil)
	}
	if err != nil {
		return authSnapshot{}, fmt.Errorf("read project or Workflow grant: %w", err)
	}
	if grant.subjectKey != subjectKey(actor.AgentID) || grant.scopeKey != projectScope(actor.ProjectID) || grant.projectID != actor.ProjectID || grant.workflowID.Valid || grant.version != actor.GrantVersion || grant.status != "active" {
		return authSnapshot{}, operationError(model.ErrorAuthorizationChanged, nil)
	}
	grantScopes, err := decodeScopes(grantActionsRaw)
	if err != nil {
		return authSnapshot{}, fmt.Errorf("decode grant actions: %w", err)
	}

	authorizePrincipal := func() (authSnapshot, error) {
		outer, e := normalizedScopes(actor.OuterScopes)
		if e != nil || !scopeContains(intersectScopes(outer, credentialScopes, grantScopes), action) {
			return authSnapshot{}, operationError(model.ErrorPermissionDenied, nil)
		}
		return authSnapshot{}, nil
	}
	if actor.WorkflowID == "" {
		return authorizePrincipal()
	}
	// Lock even the absent Workflow grant. Its first creation must serialize
	// with project-only commands, and its tombstone must never be skipped.
	var wid model.ID
	var wversion int64
	var wstatus string
	var wraw []byte
	err = tx.QueryRowContext(ctx, `SELECT grant_id, version, status, actions FROM grants
WHERE owner_id=$1 AND subject_key=$2 AND scope_key=$3 AND project_id=$4 AND workflow_id=$5`,
		actor.OwnerID, subjectKey(actor.AgentID), workflowScope(actor.ProjectID, actor.WorkflowID), actor.ProjectID, actor.WorkflowID).Scan(&wid, &wversion, &wstatus, &wraw)
	switch {
	case errors.Is(err, sql.ErrNoRows):
		if actor.WorkflowGrantID != "" || actor.WorkflowGrantVersion != 0 {
			return authSnapshot{}, operationError(model.ErrorPermissionDenied, nil)
		}
	case err != nil:
		return authSnapshot{}, fmt.Errorf("read Workflow grant: %w", err)
	default:
		if wstatus != "active" || wid != actor.WorkflowGrantID || wversion != actor.WorkflowGrantVersion || wversion <= 0 {
			return authSnapshot{}, operationError(model.ErrorAuthorizationChanged, nil)
		}
		wscopes, err := decodeScopes(wraw)
		if err != nil {
			return authSnapshot{}, err
		}
		grantScopes = intersectScopes(grantScopes, wscopes)
	}

	if action == "assignment.offer" && actor.TaskID == "" {
		return authorizePrincipal()
	}
	var sessionAgent, sessionInstance model.ID
	var sessionGeneration, sessionVersion int64
	var sessionStatus string
	var sessionScopesRaw []byte
	err = tx.QueryRowContext(ctx, `SELECT agent_id, instance_id, instance_generation, scopes, version, status
FROM task_session_permissions WHERE owner_id = $1 AND task_id = $2 AND session_key = $3`, actor.OwnerID, actor.TaskID, actor.SessionKey).
		Scan(&sessionAgent, &sessionInstance, &sessionGeneration, &sessionScopesRaw, &sessionVersion, &sessionStatus)
	if errors.Is(err, sql.ErrNoRows) {
		return authSnapshot{}, operationError(model.ErrorPermissionDenied, nil)
	}
	if err != nil {
		return authSnapshot{}, fmt.Errorf("read Task/session permission ceiling: %w", err)
	}
	if sessionAgent != actor.AgentID || sessionInstance != actor.InstanceID || sessionGeneration != actor.InstanceGeneration || sessionVersion != actor.SessionVersion || sessionStatus != "active" {
		return authSnapshot{}, operationError(model.ErrorAuthorizationChanged, nil)
	}
	sessionScopes, err := decodeScopes(sessionScopesRaw)
	if err != nil {
		return authSnapshot{}, fmt.Errorf("decode Task/session permissions: %w", err)
	}
	outerScopes, _ := normalizedScopes(actor.OuterScopes)
	effectiveScopes := intersectScopes(outerScopes, credentialScopes, grantScopes, sessionScopes)
	var delegated []byte
	err = tx.QueryRowContext(ctx, "SELECT ceiling FROM task_policies WHERE owner_id=$1 AND task_id=$2", actor.OwnerID, actor.TaskID).Scan(&delegated)
	if err == nil {
		scopes, e := decodeScopes(delegated)
		if e != nil {
			return authSnapshot{}, e
		}
		effectiveScopes = intersectScopes(effectiveScopes, scopes)
	} else if !errors.Is(err, sql.ErrNoRows) {
		return authSnapshot{}, err
	}
	if !scopeContains(effectiveScopes, action) {
		return authSnapshot{}, operationError(model.ErrorPermissionDenied, nil)
	}
	return authSnapshot{
		ProjectID: actor.ProjectID, WorkflowID: actor.WorkflowID, AgentID: actor.AgentID,
		SessionKey: actor.SessionKey, RecoveryEpoch: actor.RecoveryEpoch, WorkflowGrantID: wid, WorkflowGrantVersion: wversion,
		CredentialID: actor.CredentialID, GrantID: actor.GrantID, TaskID: actor.TaskID,
		InstanceID: actor.InstanceID, InstanceGeneration: actor.InstanceGeneration,
		CredentialVersion: credentialVersion, GrantVersion: grant.version, SessionVersion: sessionVersion,
		GrantBindingKey:    grantBindingKey(actor.GrantID, projectScope(actor.ProjectID)) + "/" + string(wid),
		InstanceBindingKey: instanceBindingKey(actor.InstanceID, actor.InstanceGeneration), Scopes: effectiveScopes,
	}, nil
}

// Check clocks after all potentially blocking locks, including the event counter.
// The shared authorization, Workflow and instance locks cover non-time changes.
func commitAuthorized(ctx context.Context, tx *sql.Tx, actor A3A4Actor, deadline time.Time, expired model.ErrorCode, trace []string) error {
	if err := checkAuthorized(ctx, tx, actor, deadline, expired, trace); err != nil {
		return err
	}
	return tx.Commit()
}

func checkAuthorized(ctx context.Context, tx *sql.Tx, actor A3A4Actor, deadline time.Time, expired model.ErrorCode, trace []string) error {
	var valid bool
	var now time.Time
	err := tx.QueryRowContext(ctx, `SELECT clock_timestamp(), EXISTS(
        SELECT 1 FROM credential_ceilings c JOIN agent_instances i ON i.owner_id=c.owner_id
        JOIN event_counters e ON e.owner_id=c.owner_id AND e.stream_id=$6 AND e.recovery_epoch=$7
        WHERE c.owner_id=$1 AND c.credential_id=$2 AND i.agent_id=$3 AND i.instance_id=$4 AND i.generation=$5
        AND (c.issuer_ref='local' OR (c.issuer_ref='oauth' AND $8::timestamptz<=clock_timestamp() AND $8::timestamptz+$9*interval '1 microsecond'>clock_timestamp()))
        AND (c.expires_at IS NULL OR c.expires_at>clock_timestamp())
        AND (i.expires_at IS NULL OR i.expires_at>clock_timestamp()))`,
		actor.OwnerID, actor.CredentialID, actor.AgentID, actor.InstanceID, actor.InstanceGeneration, rootStreamID, actor.RecoveryEpoch, actor.OnlineVerifiedAt, agent.SuggestedOAuthFreshness.Microseconds()).Scan(&now, &valid)
	if err != nil {
		return fmt.Errorf("check authorization deadline: %w", err)
	}
	if !valid {
		return operationError(model.ErrorAuthorizationChanged, trace)
	}
	if !deadline.IsZero() && !deadline.After(now) {
		return operationError(expired, trace)
	}
	return nil
}

func beginA3A4(ctx context.Context, db *sql.DB) (*sql.Tx, error) {
	if conn, ok := ctx.Value(issueConnection{}).(*sql.Conn); ok {
		return conn.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	}
	tx, err := db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return nil, fmt.Errorf("begin A3/A4 transaction: %w", err)
	}
	return tx, nil
}

func rollbackA3A4(tx *sql.Tx) { _ = tx.Rollback() }

func marshalScopes(scopes []string) ([]byte, error) {
	normalized, err := normalizedScopes(scopes)
	if err != nil {
		return nil, err
	}
	return json.Marshal(normalized)
}

// CreateGrant serializes the first active version through a stable guard key.
// A missing guard is initialized as a denial barrier and never grants access.
func (store *A3A4Store) CreateGrant(ctx context.Context, spec GrantSpec) (GrantState, error) {
	if _, err := model.ParseID(string(spec.OwnerID)); err != nil {
		return GrantState{}, operationError(model.ErrorInvalidArgument, nil)
	}
	if _, err := model.ParseID(string(spec.GrantID)); err != nil {
		return GrantState{}, operationError(model.ErrorInvalidArgument, nil)
	}
	if _, err := model.ParseID(string(spec.ProjectID)); err != nil {
		return GrantState{}, operationError(model.ErrorInvalidArgument, nil)
	}
	if _, err := model.ParseID(string(spec.AgentID)); err != nil || spec.ActorID == "" || spec.RecoveryEpoch == "" {
		return GrantState{}, operationError(model.ErrorInvalidArgument, nil)
	}
	actions, err := marshalScopes(spec.Actions)
	if err != nil {
		return GrantState{}, operationError(model.ErrorInvalidArgument, nil)
	}
	scopeKey := projectScope(spec.ProjectID)
	if spec.WorkflowID != "" {
		scopeKey = workflowScope(spec.ProjectID, spec.WorkflowID)
	}
	subject := subjectKey(spec.AgentID)
	guard := grantGuardKey(subject, scopeKey)
	trace := make([]string, 0, 3)
	if e := store.admission(ctx, spec.OwnerID); e != nil {
		return GrantState{}, e
	}
	auditErr := store.register(ctx, spec.OwnerID, spec.RecoveryEpoch, "grant.create", string(spec.GrantID), spec)
	if auditErr != nil {
		return GrantState{}, auditErr
	}
	tx, err := beginA3A4(ctx, store.db)
	if err != nil {
		return GrantState{}, err
	}
	defer rollbackA3A4(tx)
	if err := lockGuards(ctx, tx, spec.OwnerID, []string{guard}, nil, &trace); err != nil {
		return GrantState{}, err
	}
	store.checkpoint("grant", trace)
	var exists bool
	err = tx.QueryRowContext(ctx, `SELECT true FROM grants
WHERE owner_id = $1 AND subject_key = $2 AND scope_key = $3`, spec.OwnerID, subject, scopeKey).Scan(&exists)
	if err == nil {
		return GrantState{}, operationError(model.ErrorConflict, trace)
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return GrantState{}, fmt.Errorf("check existing grant: %w", err)
	}
	var workflowID any
	if spec.WorkflowID != "" {
		if _, err := model.ParseID(string(spec.WorkflowID)); err != nil {
			return GrantState{}, operationError(model.ErrorInvalidArgument, trace)
		}
		workflowID = spec.WorkflowID
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO grants
(owner_id, grant_id, project_id, workflow_id, subject_key, scope_key, actions, generation, version, status)
VALUES ($1, $2, $3, $4, $5, $6, $7, 1, 1, 'active')`, spec.OwnerID, spec.GrantID, spec.ProjectID, workflowID, subject, scopeKey, actions); err != nil {
		return GrantState{}, fmt.Errorf("create grant: %w", err)
	}
	guardGeneration, err := bumpAuthorizationGuard(ctx, tx, spec.OwnerID, guard, 0)
	if err != nil {
		return GrantState{}, err
	}
	if err := appendA3A4Event(ctx, tx, spec.OwnerID, "", spec.ActorID, spec.RecoveryEpoch, "grant.created", 1, map[string]any{"grant_id": spec.GrantID, "version": 1}, &trace); err != nil {
		return GrantState{}, err
	}
	if err := tx.Commit(); err != nil {
		return GrantState{}, fmt.Errorf("commit grant creation: %w", err)
	}
	return GrantState{GrantID: spec.GrantID, Generation: 1, Version: 1, Status: "active", Guard: guardGeneration, LockTrace: trace}, nil
}

func (store *A3A4Store) lookupGrant(ctx context.Context, ownerID, grantID model.ID) (grantRow, error) {
	var row grantRow
	err := store.db.QueryRowContext(ctx, `SELECT project_id, workflow_id, subject_key, scope_key, generation, version, status
FROM grants WHERE owner_id = $1 AND grant_id = $2`, ownerID, grantID).
		Scan(&row.projectID, &row.workflowID, &row.subjectKey, &row.scopeKey, &row.generation, &row.version, &row.status)
	return row, err
}

// RevokeGrant leaves the guard and grant rows in place and advances both
// versions. Existing assignments and leases fail closed on their next check.
func (store *A3A4Store) RevokeGrant(ctx context.Context, ownerID, grantID, actorID model.ID, recoveryEpoch string, expectedVersion int64) (GrantState, error) {
	return store.changeGrant(ctx, ownerID, grantID, actorID, recoveryEpoch, expectedVersion, nil, "revoked")
}

// ReauthorizeGrant creates a fresh active version on the same stable grant key.
// It never inserts a replacement grant ID for a tombstoned subject/scope pair.
func (store *A3A4Store) ReauthorizeGrant(ctx context.Context, ownerID, grantID, actorID model.ID, recoveryEpoch string, expectedVersion int64, actions []string) (GrantState, error) {
	encoded, err := marshalScopes(actions)
	if err != nil {
		return GrantState{}, operationError(model.ErrorInvalidArgument, nil)
	}
	return store.changeGrant(ctx, ownerID, grantID, actorID, recoveryEpoch, expectedVersion, encoded, "active")
}

func (store *A3A4Store) changeGrant(ctx context.Context, ownerID, grantID, actorID model.ID, recoveryEpoch string, expectedVersion int64, actions []byte, nextStatus string) (GrantState, error) {
	if expectedVersion <= 0 || ownerID == "" || grantID == "" || actorID == "" || recoveryEpoch == "" {
		return GrantState{}, operationError(model.ErrorInvalidArgument, nil)
	}
	hint, err := store.lookupGrant(ctx, ownerID, grantID)
	if errors.Is(err, sql.ErrNoRows) {
		return GrantState{}, operationError(model.ErrorPermissionDenied, nil)
	}
	if err != nil {
		return GrantState{}, fmt.Errorf("read grant binding hint: %w", err)
	}
	guard := grantGuardKey(hint.subjectKey, hint.scopeKey)
	trace := make([]string, 0, 3)
	if nextStatus != "revoked" {
		if e := store.admission(ctx, ownerID); e != nil {
			return GrantState{}, e
		}
	}
	if op, controlled := ctx.Value(operatorActor{}).(A3A4Actor); controlled {
		if err = store.protected(context.WithValue(ctx, approvalProbe{}, true), op, "grant.revoke", func(*sql.Tx, authSnapshot, int64) error { return nil }); err != nil {
			return GrantState{}, err
		}
	}
	auditErr := store.register(ctx, ownerID, recoveryEpoch, "grant."+nextStatus, fmt.Sprint(grantID, "/", expectedVersion), []any{actorID, grantID, expectedVersion, nextStatus, actions})
	if auditErr != nil && nextStatus != "revoked" {
		return GrantState{}, auditErr
	}
	tx, err := beginA3A4(ctx, store.db)
	if err != nil {
		return GrantState{}, err
	}
	defer rollbackA3A4(tx)
	op, controlled := ctx.Value(operatorActor{}).(A3A4Actor)
	keys := []string{guard}
	if controlled {
		keys = op.guardKeys()
	}
	if err = lockGuards(ctx, tx, ownerID, keys, nil, &trace); err != nil {
		return GrantState{}, err
	}
	if controlled {
		if _, err = store.authorize(ctx, tx, op, "grant.revoke"); err != nil {
			return GrantState{}, err
		}
		if _, _, _, err = lockWorkflow(ctx, tx, ownerID, op.WorkflowID, &trace); err != nil {
			return GrantState{}, err
		}
		if _, _, err = lockAgentAndInstance(ctx, tx, op, &trace); err != nil {
			return GrantState{}, err
		}
		if err = checkTarget(ctx, tx, op); err != nil {
			return GrantState{}, err
		}
	}
	var row grantRow
	err = tx.QueryRowContext(ctx, `SELECT project_id, workflow_id, subject_key, scope_key, generation, version, status
FROM grants WHERE owner_id = $1 AND grant_id = $2 FOR UPDATE`, ownerID, grantID).
		Scan(&row.projectID, &row.workflowID, &row.subjectKey, &row.scopeKey, &row.generation, &row.version, &row.status)
	if errors.Is(err, sql.ErrNoRows) {
		return GrantState{}, operationError(model.ErrorAuthorizationChanged, trace)
	}
	if err != nil {
		return GrantState{}, fmt.Errorf("lock grant row: %w", err)
	}
	if row.subjectKey != hint.subjectKey || row.scopeKey != hint.scopeKey || row.version != expectedVersion {
		return GrantState{}, operationError(model.ErrorAuthorizationChanged, trace)
	}
	current := agent.GrantGeneration{OwnerID: ownerID, GrantID: grantID, SubjectKey: row.subjectKey, ScopeKey: row.scopeKey, Generation: model.Generation(row.generation), Version: model.Version(row.version), Status: model.GrantStatus(row.status)}
	if nextStatus == "active" {
		next := current
		next.Generation++
		next.Version++
		next.Status = model.GrantStatusActive
		err = agent.ReauthorizeGrant(current, next, model.Version(expectedVersion))
	} else {
		err = agent.CheckGrantTransition(current.Status, model.GrantStatusRevoked)
	}
	if err != nil {
		return GrantState{}, operationError(model.ErrorConflict, trace)
	}
	var result sql.Result
	if nextStatus == "revoked" {
		result, err = tx.ExecContext(ctx, `UPDATE grants SET status = 'revoked', generation = generation + 1,
version = version + 1, updated_at = now() WHERE owner_id = $1 AND grant_id = $2`, ownerID, grantID)
	} else {
		result, err = tx.ExecContext(ctx, `UPDATE grants SET actions = $1, status = 'active', generation = generation + 1,
version = version + 1, updated_at = now() WHERE owner_id = $2 AND grant_id = $3`, actions, ownerID, grantID)
	}
	if err != nil {
		return GrantState{}, fmt.Errorf("advance grant version: %w", err)
	}
	if err := requireOneRow(result, "advance grant version"); err != nil {
		return GrantState{}, err
	}
	if nextStatus == "revoked" {
		field, versionField := "grant_id", "grant_version"
		if row.workflowID.Valid {
			field, versionField = "workflow_grant_id", "workflow_grant_version"
		}
		if err := invalidateBoundSubscriptions(ctx, tx, ownerID, field, string(grantID), versionField, row.version, "", &trace); err != nil {
			return GrantState{}, err
		}
	}
	guardGeneration, err := bumpAuthorizationGuard(ctx, tx, ownerID, guard, expectedVersion)
	if err != nil {
		return GrantState{}, err
	}
	if err := appendA3A4Event(ctx, tx, ownerID, "", actorID, recoveryEpoch, "grant."+nextStatus, row.version+1, map[string]any{"grant_id": grantID, "version": row.version + 1, "cancel_previous": nextStatus == "revoked"}, &trace); err != nil {
		return GrantState{}, err
	}
	if controlled {
		if err = checkAuthorized(ctx, tx, op, time.Time{}, "", trace); err != nil {
			return GrantState{}, err
		}
	}
	if err := tx.Commit(); err != nil {
		return GrantState{}, fmt.Errorf("commit grant version: %w", err)
	}
	if auditErr != nil {
		return GrantState{}, auditErr
	}
	return GrantState{GrantID: grantID, Generation: row.generation + 1, Version: row.version + 1, Status: nextStatus, Guard: guardGeneration, LockTrace: trace}, nil
}

// SetCredentialCeiling initializes a local credential row or advances its
// version under the credential guard. A status change invalidates old leases.
func (store *A3A4Store) SetCredentialCeiling(ctx context.Context, spec CredentialSpec) (int64, []string, error) {
	if _, err := model.ParseID(string(spec.OwnerID)); err != nil {
		return 0, nil, operationError(model.ErrorInvalidArgument, nil)
	}
	if _, err := model.ParseID(string(spec.CredentialID)); err != nil || spec.SubjectKey == "" || spec.ActorID == "" || spec.ExpectedVersion < 0 || spec.RecoveryEpoch == "" {
		return 0, nil, operationError(model.ErrorInvalidArgument, nil)
	}
	if spec.Status == "" {
		spec.Status = "active"
	}
	if spec.Status != "active" && spec.Status != "revoked" {
		return 0, nil, operationError(model.ErrorInvalidArgument, nil)
	}
	scopes, err := marshalScopes(spec.Scopes)
	if err != nil {
		return 0, nil, operationError(model.ErrorInvalidArgument, nil)
	}
	guard := credentialGuardKey(spec.CredentialID)
	trace := make([]string, 0, 2)
	if spec.Status != "revoked" {
		if e := store.admission(ctx, spec.OwnerID); e != nil {
			return 0, nil, e
		}
	}
	auditErr := store.register(ctx, spec.OwnerID, spec.RecoveryEpoch, "credential."+spec.Status, fmt.Sprint(spec.CredentialID, "/", spec.ExpectedVersion), spec)
	if auditErr != nil && spec.Status != "revoked" {
		return 0, nil, auditErr
	}
	tx, err := beginA3A4(ctx, store.db)
	if err != nil {
		return 0, nil, err
	}
	defer rollbackA3A4(tx)
	if err := lockGuards(ctx, tx, spec.OwnerID, []string{guard}, nil, &trace); err != nil {
		return 0, nil, err
	}
	var currentVersion int64
	var currentSubject, currentStatus string
	err = tx.QueryRowContext(ctx, `SELECT version,subject_key,status FROM credential_ceilings
WHERE owner_id = $1 AND credential_id = $2 FOR UPDATE`, spec.OwnerID, spec.CredentialID).Scan(&currentVersion, &currentSubject, &currentStatus)
	if errors.Is(err, sql.ErrNoRows) {
		if spec.ExpectedVersion != 0 {
			return 0, nil, operationError(model.ErrorAuthorizationChanged, trace)
		}
		if _, err := tx.ExecContext(ctx, `INSERT INTO credential_ceilings
(owner_id, credential_id, issuer_ref, subject_key, scopes, version, status)
VALUES ($1, $2, CASE WHEN $6 THEN 'oauth' ELSE 'local' END, $3, $4, 1, $5)`, spec.OwnerID, spec.CredentialID, spec.SubjectKey, scopes, spec.Status, spec.OAuth); err != nil {
			return 0, nil, fmt.Errorf("create credential ceiling: %w", err)
		}
		currentVersion = 1
	} else if err != nil {
		return 0, nil, fmt.Errorf("lock credential ceiling: %w", err)
	} else {
		if currentVersion != spec.ExpectedVersion || currentSubject != spec.SubjectKey || currentStatus != "active" {
			return 0, nil, operationError(model.ErrorAuthorizationChanged, trace)
		}
		result, err := tx.ExecContext(ctx, `UPDATE credential_ceilings SET scopes = $1, version = version + 1,
status = $2, updated_at = now() WHERE owner_id = $3 AND credential_id = $4 AND subject_key = $5`, scopes, spec.Status, spec.OwnerID, spec.CredentialID, spec.SubjectKey)
		if err != nil {
			return 0, nil, fmt.Errorf("advance credential ceiling: %w", err)
		}
		if err := requireOneRow(result, "advance credential ceiling"); err != nil {
			return 0, nil, err
		}
		currentVersion++
	}
	if err := invalidateBoundSubscriptions(ctx, tx, spec.OwnerID, "credential_id", string(spec.CredentialID), "credential_version", currentVersion-1, "", &trace); err != nil {
		return 0, nil, err
	}
	guardGeneration, err := bumpAuthorizationGuard(ctx, tx, spec.OwnerID, guard, spec.ExpectedVersion)
	if err != nil {
		return 0, nil, err
	}
	if err := appendA3A4Event(ctx, tx, spec.OwnerID, "", spec.ActorID, spec.RecoveryEpoch, "credential.ceiling_changed", currentVersion, map[string]any{"credential_id": spec.CredentialID, "version": currentVersion, "guard_generation": guardGeneration, "cancel_previous": currentVersion > 1}, &trace); err != nil {
		return 0, nil, err
	}
	if err := tx.Commit(); err != nil {
		return 0, nil, fmt.Errorf("commit credential ceiling: %w", err)
	}
	if auditErr != nil {
		return 0, nil, auditErr
	}
	return currentVersion, trace, nil
}

// SetTaskSessionPermissions stores a versioned task/session ceiling under a
// stable guard. Replacing or withdrawing it never resets its version.
func (store *A3A4Store) SetTaskSessionPermissions(ctx context.Context, spec SessionPermissionSpec) (int64, []string, error) {
	if _, err := model.ParseID(string(spec.OwnerID)); err != nil {
		return 0, nil, operationError(model.ErrorInvalidArgument, nil)
	}
	for _, id := range []model.ID{spec.TaskID, spec.AgentID, spec.InstanceID, spec.ActorID} {
		if _, err := model.ParseID(string(id)); err != nil {
			return 0, nil, operationError(model.ErrorInvalidArgument, nil)
		}
	}
	if spec.SessionKey == "" || spec.InstanceGeneration <= 0 || spec.ExpectedVersion < 0 || spec.RecoveryEpoch == "" {
		return 0, nil, operationError(model.ErrorInvalidArgument, nil)
	}
	if spec.Status == "" {
		spec.Status = "active"
	}
	if spec.Status != "active" && spec.Status != "revoked" {
		return 0, nil, operationError(model.ErrorInvalidArgument, nil)
	}
	scopes, err := marshalScopes(spec.Scopes)
	if err != nil {
		return 0, nil, operationError(model.ErrorInvalidArgument, nil)
	}
	guard := sessionGuardKey(spec.TaskID, spec.SessionKey)
	trace := make([]string, 0, 2)
	if spec.Status != "revoked" {
		if e := store.admission(ctx, spec.OwnerID); e != nil {
			return 0, nil, e
		}
	}
	auditErr := store.register(ctx, spec.OwnerID, spec.RecoveryEpoch, "session."+spec.Status, fmt.Sprint(spec.TaskID, "/", spec.SessionKey, "/", spec.ExpectedVersion), spec)
	if auditErr != nil && spec.Status != "revoked" {
		return 0, nil, auditErr
	}
	tx, err := beginA3A4(ctx, store.db)
	if err != nil {
		return 0, nil, err
	}
	defer rollbackA3A4(tx)
	if err := lockGuards(ctx, tx, spec.OwnerID, []string{guard}, nil, &trace); err != nil {
		return 0, nil, err
	}
	var currentVersion int64
	err = tx.QueryRowContext(ctx, `SELECT version FROM task_session_permissions
WHERE owner_id = $1 AND task_id = $2 AND session_key = $3 FOR UPDATE`, spec.OwnerID, spec.TaskID, spec.SessionKey).Scan(&currentVersion)
	if errors.Is(err, sql.ErrNoRows) {
		if spec.ExpectedVersion != 0 {
			return 0, nil, operationError(model.ErrorAuthorizationChanged, trace)
		}
		if _, err := tx.ExecContext(ctx, `INSERT INTO task_session_permissions
(owner_id, task_id, session_key, agent_id, instance_id, instance_generation, scopes, version, status)
VALUES ($1, $2, $3, $4, $5, $6, $7, 1, $8)`, spec.OwnerID, spec.TaskID, spec.SessionKey, spec.AgentID, spec.InstanceID, spec.InstanceGeneration, scopes, spec.Status); err != nil {
			return 0, nil, fmt.Errorf("create task/session permissions: %w", err)
		}
		currentVersion = 1
	} else if err != nil {
		return 0, nil, fmt.Errorf("lock task/session permissions: %w", err)
	} else {
		if currentVersion != spec.ExpectedVersion {
			return 0, nil, operationError(model.ErrorAuthorizationChanged, trace)
		}
		result, err := tx.ExecContext(ctx, `UPDATE task_session_permissions SET agent_id = $1, instance_id = $2,
instance_generation = $3, scopes = $4, version = version + 1, status = $5, updated_at = now()
WHERE owner_id = $6 AND task_id = $7 AND session_key = $8`, spec.AgentID, spec.InstanceID, spec.InstanceGeneration, scopes, spec.Status, spec.OwnerID, spec.TaskID, spec.SessionKey)
		if err != nil {
			return 0, nil, fmt.Errorf("advance task/session permissions: %w", err)
		}
		if err := requireOneRow(result, "advance task/session permissions"); err != nil {
			return 0, nil, err
		}
		currentVersion++
	}
	if err := invalidateBoundSubscriptions(ctx, tx, spec.OwnerID, "session_key", spec.SessionKey, "session_version", currentVersion-1, spec.TaskID, &trace); err != nil {
		return 0, nil, err
	}
	if _, err := bumpAuthorizationGuard(ctx, tx, spec.OwnerID, guard, spec.ExpectedVersion); err != nil {
		return 0, nil, err
	}
	if err := appendA3A4Event(ctx, tx, spec.OwnerID, "", spec.ActorID, spec.RecoveryEpoch, "session.permissions_changed", currentVersion, map[string]any{"task_id": spec.TaskID, "session_key": spec.SessionKey, "cancel_previous": currentVersion > 1}, &trace); err != nil {
		return 0, nil, err
	}
	if err := tx.Commit(); err != nil {
		return 0, nil, fmt.Errorf("commit task/session permissions: %w", err)
	}
	if auditErr != nil {
		return 0, nil, auditErr
	}
	return currentVersion, trace, nil
}

func invalidateBoundSubscriptions(ctx context.Context, tx *sql.Tx, ownerID model.ID, bindingField, bindingValue, versionField string, priorVersion int64, taskID model.ID, trace *[]string) error {
	if bindingField == "" || bindingValue == "" || versionField == "" || priorVersion <= 0 {
		return nil
	}
	rows, err := tx.QueryContext(ctx, `SELECT subscription_id, binding_key, revision FROM subscriptions
WHERE owner_id = $1 AND status = 'active'
AND filters->'authorization_binding'->>$2 = $3
AND filters->'authorization_binding'->>$4 = $5
AND ($6::text='' OR filters->'authorization_binding'->>'task_id'=$6)
ORDER BY subscription_id FOR UPDATE`, ownerID, bindingField, bindingValue, versionField, fmt.Sprint(priorVersion), string(taskID))
	if err != nil {
		return fmt.Errorf("lock subscriptions bound to changed authorization: %w", err)
	}
	defer func() { _ = rows.Close() }()
	type subscriptionRow struct {
		id         model.ID
		bindingKey string
		revision   int64
	}
	var subscriptions []subscriptionRow
	for rows.Next() {
		var row subscriptionRow
		if err := rows.Scan(&row.id, &row.bindingKey, &row.revision); err != nil {
			return fmt.Errorf("read bound subscription: %w", err)
		}
		subscriptions = append(subscriptions, row)
	}
	if err := rows.Err(); err != nil {
		return fmt.Errorf("finish bound subscription scan: %w", err)
	}
	for _, subscription := range subscriptions {
		if _, err := tx.ExecContext(ctx, `UPDATE subscriptions SET status = 'unsubscribed', revision = revision + 1, updated_at = now()
WHERE owner_id = $1 AND subscription_id = $2 AND status = 'active'`, ownerID, subscription.id); err != nil {
			return fmt.Errorf("soft revoke subscription: %w", err)
		}
		if _, err := tx.ExecContext(ctx, `UPDATE subscription_bindings SET revision = GREATEST(revision, $1), updated_at = now()
WHERE owner_id = $2 AND binding_key = $3 AND current_subscription_id = $4`, subscription.revision+1, ownerID, subscription.bindingKey, subscription.id); err != nil {
			return fmt.Errorf("advance subscription binding revision: %w", err)
		}
		*trace = append(*trace, "subscription/"+string(subscription.id))
	}
	return nil
}

func requireOneRow(result sql.Result, operation string) error {
	rows, err := result.RowsAffected()
	if err != nil {
		return fmt.Errorf("count rows for %s: %w", operation, err)
	}
	if rows != 1 {
		return fmt.Errorf("%s changed %d rows, want one", operation, rows)
	}
	return nil
}

func appendA3A4Event(ctx context.Context, tx *sql.Tx, ownerID, workflowID, actorID model.ID, epoch, eventType string, revision int64, payload map[string]any, trace *[]string) error {
	if payload["cancel_previous"] == true || eventType == "result.submitted" || eventType == "round.edited" {
		if err := orderInvalidation(ctx, tx, ownerID); err != nil {
			return err
		}
	}
	if ownerID == "" || actorID == "" || epoch == "" {
		return errors.New("owner, actor and externally supplied recovery epoch are required for events")
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO event_counters (owner_id, stream_id, recovery_epoch, next_sequence)
VALUES ($1, $2, $3, 1) ON CONFLICT (owner_id, stream_id) DO NOTHING`, ownerID, rootStreamID, epoch); err != nil {
		return fmt.Errorf("initialize event counter: %w", err)
	}
	var storedEpoch string
	var sequence int64
	if err := tx.QueryRowContext(ctx, `SELECT recovery_epoch, next_sequence FROM event_counters
WHERE owner_id = $1 AND stream_id = $2 FOR UPDATE`, ownerID, rootStreamID).Scan(&storedEpoch, &sequence); err != nil {
		return fmt.Errorf("lock event counter: %w", err)
	}
	*trace = append(*trace, "event_counter/"+rootStreamID)
	if storedEpoch != epoch {
		return operationError(model.ErrorBlocked, *trace)
	}
	eventID, err := model.NewID()
	if err != nil {
		return fmt.Errorf("create event ID: %w", err)
	}
	encodedPayload, err := json.Marshal(payload)
	if err != nil {
		return fmt.Errorf("encode event payload: %w", err)
	}
	var workflow any
	if workflowID != "" {
		workflow = workflowID
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO events
(owner_id, event_id, recovery_epoch, stream_id, sequence, workflow_id, actor_id, event_type, schema_version, object_revision, payload,task_id)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, 1, $9, $10,($10::jsonb->>'task_id')::uuid)`, ownerID, eventID, epoch, rootStreamID, sequence, workflow, actorID, eventType, revision, encodedPayload); err != nil {
		return fmt.Errorf("append A3/A4 event: %w", err)
	}
	if eventType == "dispatch.offered" {
		if _, err := tx.ExecContext(ctx, `INSERT INTO wake_outbox(owner_id,event_id,destination_key,delivery_metadata)
 SELECT s.owner_id,$2,s.subscription_id::text,jsonb_build_object('revision',s.revision,'dispatch_id',$4::text)
 FROM subscriptions s JOIN subscription_bindings b ON b.owner_id=s.owner_id AND b.binding_key=s.binding_key AND b.current_subscription_id=s.subscription_id AND b.revision=s.revision
 WHERE s.owner_id=$1 AND s.filters->>'audience'=$3 AND s.status='active' AND s.expires_at>clock_timestamp()`, ownerID, eventID, payload["binding"], payload["dispatch_id"]); err != nil {
			return err
		}
	}
	if payload["cancel_previous"] == true {
		if _, err := tx.ExecContext(ctx, `INSERT INTO wake_outbox(owner_id,event_id,destination_key,delivery_metadata)
        VALUES ($1,$2,'cancel_previous_authorization',$3)`, ownerID, eventID, encodedPayload); err != nil {
			return fmt.Errorf("queue authorization cancellation: %w", err)
		}
	}
	if _, err := tx.ExecContext(ctx, `UPDATE event_counters SET next_sequence = next_sequence + 1, updated_at = now()
WHERE owner_id = $1 AND stream_id = $2`, ownerID, rootStreamID); err != nil {
		return fmt.Errorf("advance event counter: %w", err)
	}
	return nil
}

func digestJSON(value any) (string, []byte, error) {
	encoded, err := json.Marshal(value)
	if err != nil {
		return "", nil, err
	}
	digest := sha256.Sum256(encoded)
	return hex.EncodeToString(digest[:]), encoded, nil
}

func validResultPayload(payload json.RawMessage) ([]byte, string, error) {
	var decoded any
	if !json.Valid(payload) {
		return nil, "", errors.New("result payload must be valid JSON")
	}
	decoder := json.NewDecoder(strings.NewReader(string(payload)))
	decoder.UseNumber()
	if err := decoder.Decode(&decoded); err != nil {
		return nil, "", err
	}
	// Go struct decoding accepts aliases such as "Head", whereas JSONB key
	// extraction is case-sensitive. Use one spelling throughout the chain.
	if fields, ok := decoded.(map[string]any); ok {
		for key := range fields {
			for _, name := range []string{"repository", "base", "head", "ref", "tested", "manifest", "acceptance"} {
				if key != name && strings.EqualFold(key, name) {
					return nil, "", errors.New("noncanonical delivery field")
				}
			}
		}
	}
	encoded, err := json.Marshal(decoded)
	if err != nil {
		return nil, "", err
	}
	digest := sha256.Sum256(encoded)
	return encoded, hex.EncodeToString(digest[:]), nil
}
