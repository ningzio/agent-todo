package hub

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/ningzio/agent-todo/loom/internal/platform/postgres"
	"github.com/ningzio/agent-todo/loom/model"
)

type AgentInfo struct {
	ID                model.ID        `json:"agent_id"`
	Name              string          `json:"name"`
	Description       string          `json:"description"`
	Status            string          `json:"status"`
	CardVersion       int64           `json:"card_version"`
	Capabilities      map[string]bool `json:"capabilities"`
	Skills            []string        `json:"skills"`
	Permissions       []string        `json:"permissions"`
	PermissionVersion int64           `json:"permission_version"`
}

type TokenInfo struct {
	ID        model.ID   `json:"token_id"`
	AgentID   model.ID   `json:"agent_id"`
	Scopes    []string   `json:"scopes"`
	CreatedAt time.Time  `json:"created_at"`
	RevokedAt *time.Time `json:"revoked_at,omitempty"`
}

type GrantInfo struct {
	ID         model.ID `json:"grant_id"`
	ProjectID  model.ID `json:"project_id"`
	WorkflowID model.ID `json:"workflow_id,omitempty"`
	AgentID    model.ID `json:"agent_id"`
	Actions    []string `json:"actions"`
	Generation int64    `json:"generation"`
	Version    int64    `json:"version"`
	Status     string   `json:"status"`
}

// RegisterAgentFor lets an authorized manager register another agent identity.
// Ordinary agents can only refresh their own Agent Card.
func (service *Service) RegisterAgentFor(ctx context.Context, principal Principal, agentID model.ID, card AgentCard, permissions []string) (AgentInstance, error) {
	if !principal.Allows("agent.register") {
		return AgentInstance{}, ErrForbidden
	}
	if agentID == "" {
		agentID = principal.AgentID
	}
	if _, err := model.ParseID(string(agentID)); err != nil {
		return AgentInstance{}, ErrForbidden
	}
	if agentID != principal.AgentID && !principal.Allows("agent.manage") {
		return AgentInstance{}, ErrForbidden
	}
	delegated := principal
	delegated.AgentID = agentID
	instance, err := service.RegisterAgent(ctx, delegated, card)
	if err != nil {
		return AgentInstance{}, err
	}
	if len(permissions) == 0 {
		permissions = intersectScopes(defaultScopes, principal.Scopes)
		if agentID == principal.AgentID {
			return instance, nil
		}
	}
	if len(permissions) == 0 {
		return AgentInstance{}, ErrForbidden
	}
	normalized, err := normalizeScopes(permissions)
	if err != nil {
		return AgentInstance{}, ErrForbidden
	}
	for _, scope := range normalized {
		if !principal.Allows(scope) {
			return AgentInstance{}, ErrForbidden
		}
	}
	encoded, err := json.Marshal(normalized)
	if err != nil {
		return AgentInstance{}, err
	}
	_, err = service.db.ExecContext(ctx, `INSERT INTO hub_agent_permissions(owner_id,agent_id,version,scopes)
VALUES($1,$2,1,$3) ON CONFLICT(owner_id,agent_id) DO UPDATE SET version=hub_agent_permissions.version+1,scopes=excluded.scopes,updated_at=clock_timestamp()`, principal.OwnerID, agentID, encoded)
	if err != nil {
		return AgentInstance{}, fmt.Errorf("save agent permissions: %w", err)
	}
	return instance, nil
}

func (service *Service) ListAgents(ctx context.Context, principal Principal) ([]AgentInfo, error) {
	if !principal.Allows("agent.list") {
		return nil, ErrForbidden
	}
	rows, err := service.db.QueryContext(ctx, `SELECT a.agent_id,a.display_name,a.status,a.current_card_version,
COALESCE(c.description,''),COALESCE(c.capabilities,'{}'::jsonb),COALESCE(c.skills,'[]'::jsonb),
COALESCE(p.scopes,'[]'::jsonb),COALESCE(p.version,0)
FROM agents a LEFT JOIN agent_cards c ON c.owner_id=a.owner_id AND c.agent_id=a.agent_id AND c.card_version=a.current_card_version
LEFT JOIN hub_agent_permissions p ON p.owner_id=a.owner_id AND p.agent_id=a.agent_id
WHERE a.owner_id=$1 ORDER BY a.agent_id`, principal.OwnerID)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var agents []AgentInfo
	for rows.Next() {
		var item AgentInfo
		var capabilities, skills, permissions []byte
		if err := rows.Scan(&item.ID, &item.Name, &item.Status, &item.CardVersion, &item.Description, &capabilities, &skills, &permissions, &item.PermissionVersion); err != nil {
			return nil, err
		}
		if json.Unmarshal(capabilities, &item.Capabilities) != nil || json.Unmarshal(skills, &item.Skills) != nil || json.Unmarshal(permissions, &item.Permissions) != nil {
			return nil, errors.New("stored agent metadata is invalid")
		}
		agents = append(agents, item)
	}
	return agents, rows.Err()
}

// CreateToken applies the caller's live scope ceiling before issuing a child PAT.
func (service *Service) CreateToken(ctx context.Context, principal Principal, agentID model.ID, scopes []string) (IssuedPAT, error) {
	if !principal.Allows("token.create") || agentID == "" {
		return IssuedPAT{}, ErrForbidden
	}
	if agentID != principal.AgentID && !principal.Allows("agent.manage") {
		return IssuedPAT{}, ErrForbidden
	}
	if len(scopes) == 0 {
		scopes = append([]string(nil), principal.Scopes...)
	}
	normalized, err := normalizeScopes(scopes)
	if err != nil {
		return IssuedPAT{}, ErrForbidden
	}
	for _, scope := range normalized {
		if !principal.Allows(scope) {
			return IssuedPAT{}, ErrForbidden
		}
	}
	var registered bool
	if err := service.db.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM agents WHERE owner_id=$1 AND agent_id=$2 AND status='active')`, principal.OwnerID, agentID).Scan(&registered); err != nil {
		return IssuedPAT{}, err
	}
	if !registered {
		return IssuedPAT{}, ErrNotFound
	}
	return service.IssuePAT(ctx, principal.OwnerID, agentID, normalized)
}

func (service *Service) ListTokens(ctx context.Context, principal Principal, includeRevoked bool) ([]TokenInfo, error) {
	if !principal.Allows("token.list") {
		return nil, ErrForbidden
	}
	query := `SELECT token_id,agent_id,scopes,created_at,revoked_at FROM hub_tokens WHERE owner_id=$1`
	if !includeRevoked {
		query += ` AND revoked_at IS NULL`
	}
	query += ` ORDER BY created_at DESC,token_id`
	rows, err := service.db.QueryContext(ctx, query, principal.OwnerID)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var tokens []TokenInfo
	for rows.Next() {
		var item TokenInfo
		var scopes []byte
		var revoked sql.NullTime
		if err := rows.Scan(&item.ID, &item.AgentID, &scopes, &item.CreatedAt, &revoked); err != nil {
			return nil, err
		}
		if json.Unmarshal(scopes, &item.Scopes) != nil {
			return nil, errors.New("stored token scope metadata is invalid")
		}
		if revoked.Valid {
			at := revoked.Time
			item.RevokedAt = &at
		}
		tokens = append(tokens, item)
	}
	return tokens, rows.Err()
}

func (service *Service) RevokeToken(ctx context.Context, principal Principal, tokenID model.ID) error {
	if !principal.Allows("token.revoke") {
		return ErrForbidden
	}
	if _, err := model.ParseID(string(tokenID)); err != nil {
		return ErrNotFound
	}
	var target Principal
	var rawScopes []byte
	var revoked sql.NullTime
	err := service.db.QueryRowContext(ctx, `SELECT token_id,owner_id,agent_id,credential_id,scopes,revoked_at
FROM hub_tokens WHERE owner_id=$1 AND token_id=$2`, principal.OwnerID, tokenID).Scan(&target.TokenID, &target.OwnerID, &target.AgentID, &target.CredentialID, &rawScopes, &revoked)
	if errors.Is(err, sql.ErrNoRows) {
		return ErrNotFound
	}
	if err != nil {
		return err
	}
	if revoked.Valid {
		return nil
	}
	return service.revokeCredential(ctx, target)
}

type projectGrantRow struct {
	GrantID    model.ID
	ProjectID  model.ID
	WorkflowID sql.NullString
	AgentID    model.ID
	Actions    []byte
	Generation int64
	Version    int64
	Status     string
}

func (service *Service) ListGrants(ctx context.Context, principal Principal, projectID model.ID) ([]GrantInfo, error) {
	if !principal.Allows("grant.list") {
		return nil, ErrForbidden
	}
	query := `SELECT grant_id,project_id,workflow_id,subject_key,actions,generation,version,status FROM grants WHERE owner_id=$1`
	args := []any{principal.OwnerID}
	if projectID != "" {
		query += ` AND project_id=$2`
		args = append(args, projectID)
	}
	query += ` ORDER BY project_id,grant_id`
	rows, err := service.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var grants []GrantInfo
	for rows.Next() {
		var item GrantInfo
		var workflow sql.NullString
		var subject string
		var actions []byte
		if err := rows.Scan(&item.ID, &item.ProjectID, &workflow, &subject, &actions, &item.Generation, &item.Version, &item.Status); err != nil {
			return nil, err
		}
		const prefix = "agent/"
		if len(subject) <= len(prefix) || subject[:len(prefix)] != prefix {
			continue
		}
		item.AgentID = model.ID(subject[len(prefix):])
		if workflow.Valid {
			item.WorkflowID = model.ID(workflow.String)
		}
		if json.Unmarshal(actions, &item.Actions) != nil {
			return nil, errors.New("stored grant actions are invalid")
		}
		grants = append(grants, item)
	}
	return grants, rows.Err()
}

func (service *Service) CreateGrant(ctx context.Context, principal Principal, projectID, agentID model.ID, actions []string) (GrantInfo, error) {
	if !principal.Allows("grant.create") || projectID == "" || agentID == "" || len(actions) == 0 {
		return GrantInfo{}, ErrForbidden
	}
	for _, action := range actions {
		if !principal.Allows(action) {
			return GrantInfo{}, ErrForbidden
		}
	}
	var exists bool
	if err := service.db.QueryRowContext(ctx, `SELECT EXISTS(SELECT FROM agents WHERE owner_id=$1 AND agent_id=$2 AND status='active')`, principal.OwnerID, agentID).Scan(&exists); err != nil {
		return GrantInfo{}, err
	}
	if !exists {
		return GrantInfo{}, ErrNotFound
	}
	var prior projectGrantRow
	err := service.db.QueryRowContext(ctx, `SELECT grant_id,project_id,workflow_id,subject_key,actions,generation,version,status FROM grants
WHERE owner_id=$1 AND project_id=$2 AND workflow_id IS NULL AND subject_key=$3`, principal.OwnerID, projectID, "agent/"+string(agentID)).Scan(&prior.GrantID, &prior.ProjectID, &prior.WorkflowID, new(string), &prior.Actions, &prior.Generation, &prior.Version, &prior.Status)
	if err == nil {
		if prior.Status == "active" {
			return GrantInfo{}, ErrConflict
		}
		state, err := service.kernel.ReauthorizeGrant(ctx, principal.OwnerID, prior.GrantID, principal.OwnerID, service.epoch, prior.Version, actions)
		if err != nil {
			return GrantInfo{}, err
		}
		return GrantInfo{ID: state.GrantID, ProjectID: projectID, AgentID: agentID, Actions: actions, Generation: state.Generation, Version: state.Version, Status: state.Status}, nil
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return GrantInfo{}, err
	}
	grantID, err := model.NewID()
	if err != nil {
		return GrantInfo{}, err
	}
	state, err := service.kernel.CreateGrant(ctx, postgres.GrantSpec{OwnerID: principal.OwnerID, GrantID: grantID, ProjectID: projectID, AgentID: agentID, Actions: actions, ActorID: principal.OwnerID, RecoveryEpoch: service.epoch})
	if err != nil {
		return GrantInfo{}, err
	}
	return GrantInfo{ID: grantID, ProjectID: projectID, AgentID: agentID, Actions: actions, Generation: state.Generation, Version: state.Version, Status: state.Status}, nil
}

func (service *Service) RevokeGrant(ctx context.Context, principal Principal, grantID model.ID, expectedVersion int64) (GrantInfo, error) {
	if !principal.Allows("grant.revoke") || expectedVersion <= 0 {
		return GrantInfo{}, ErrForbidden
	}
	var prior projectGrantRow
	var subject string
	err := service.db.QueryRowContext(ctx, `SELECT grant_id,project_id,workflow_id,subject_key,actions,generation,version,status FROM grants
WHERE owner_id=$1 AND grant_id=$2`, principal.OwnerID, grantID).Scan(&prior.GrantID, &prior.ProjectID, &prior.WorkflowID, &subject, &prior.Actions, &prior.Generation, &prior.Version, &prior.Status)
	if errors.Is(err, sql.ErrNoRows) {
		return GrantInfo{}, ErrNotFound
	}
	if err != nil {
		return GrantInfo{}, err
	}
	const prefix = "agent/"
	if len(subject) <= len(prefix) || subject[:len(prefix)] != prefix {
		return GrantInfo{}, ErrForbidden
	}
	if prior.Version != expectedVersion {
		return GrantInfo{}, ErrConflict
	}
	state, err := service.kernel.RevokeGrant(ctx, principal.OwnerID, grantID, principal.OwnerID, service.epoch, expectedVersion)
	if err != nil {
		return GrantInfo{}, err
	}
	var actions []string
	if json.Unmarshal(prior.Actions, &actions) != nil {
		return GrantInfo{}, errors.New("stored grant actions are invalid")
	}
	item := GrantInfo{ID: grantID, ProjectID: prior.ProjectID, AgentID: model.ID(subject[len(prefix):]), Actions: actions, Generation: state.Generation, Version: state.Version, Status: state.Status}
	if prior.WorkflowID.Valid {
		item.WorkflowID = model.ID(prior.WorkflowID.String)
	}
	return item, nil
}

func (service *Service) revokeCredential(ctx context.Context, target Principal) error {
	var scopes []byte
	var version int64
	err := service.db.QueryRowContext(ctx, `SELECT scopes,version FROM credential_ceilings WHERE owner_id=$1 AND credential_id=$2 AND status='active'`, target.OwnerID, target.CredentialID).Scan(&scopes, &version)
	if errors.Is(err, sql.ErrNoRows) {
		return ErrUnauthorized
	}
	if err != nil {
		return err
	}
	var parsed []string
	if err := json.Unmarshal(scopes, &parsed); err != nil {
		return fmt.Errorf("decode credential scopes: %w", err)
	}
	if _, _, err := service.kernel.SetCredentialCeiling(ctx, postgres.CredentialSpec{OwnerID: target.OwnerID, CredentialID: target.CredentialID, SubjectKey: "agent/" + string(target.AgentID), Scopes: parsed, Status: "revoked", ExpectedVersion: version, ActorID: target.OwnerID, RecoveryEpoch: service.epoch}); err != nil {
		return err
	}
	result, err := service.db.ExecContext(ctx, `UPDATE hub_tokens SET revoked_at=clock_timestamp() WHERE owner_id=$1 AND token_id=$2 AND revoked_at IS NULL`, target.OwnerID, target.TokenID)
	if err != nil {
		return err
	}
	rows, err := result.RowsAffected()
	if err != nil {
		return err
	}
	if rows != 1 {
		return ErrUnauthorized
	}
	return nil
}
