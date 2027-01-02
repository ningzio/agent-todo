package hub

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"database/sql"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"github.com/ningzio/agent-todo/loom/internal/platform/postgres"
	"github.com/ningzio/agent-todo/loom/internal/result"
	"github.com/ningzio/agent-todo/loom/model"
)

var (
	ErrUnauthorized = errors.New("unauthorized")
	ErrForbidden    = errors.New("forbidden")
	ErrNotFound     = errors.New("not found")
	ErrConflict     = errors.New("conflict")
)

const (
	defaultLeaseDuration = 60 * time.Second
	// Keep an unresponsive instance eligible long enough for its lease to
	// expire. The next subscribed worker can then retire that lease through
	// the kernel's expiry path, which quarantines the old physical slot.
	instanceTTL   = 2 * defaultLeaseDuration
	ArtifactLimit = 8 << 20
)

var kernelScopes = []string{
	"assignment.read", "assignment.subscribe", "task.cancel", "task.claim", "task.effect", "task.rework",
	"task.expand", "task.progress", "task.reconcile", "task.renew", "task.start", "task.submit",
}

var defaultScopes = []string{
	"agent.deregister", "agent.heartbeat", "agent.list", "agent.manage", "agent.register",
	"artifact.read", "artifact.write", "assignment.read", "assignment.subscribe",
	"events.read", "events.subscribe", "grant.create", "grant.list", "grant.revoke",
	"result.read", "subscription.manage", "task.block", "task.cancel", "task.claim",
	"task.clarify", "task.create", "task.fail", "task.list", "task.progress", "task.read",
	"task.reconcile", "task.renew", "task.rework", "task.review", "task.start", "task.submit",
	"token.create", "token.list", "token.revoke", "workflow.cancel", "workflow.create", "workflow.read",
}

// Service is the single-node host boundary. Request credentials are resolved
// here and converted to trusted kernel identity snapshots before A3/A4 calls.
type Service struct {
	db       *sql.DB
	kernel   *postgres.A3A4Store
	blobs    result.BlobStore
	epoch    string
	auditDir string
}

// New applies embedded migrations before opening the host authorization
// journal. The journal and recovery epoch live outside PostgreSQL.
func New(ctx context.Context, db *sql.DB, auditDir string, blobs result.BlobStore) (*Service, error) {
	if db == nil || strings.TrimSpace(auditDir) == "" || blobs == nil {
		return nil, errors.New("database, audit directory, and blob store are required")
	}
	if err := postgres.ApplyMigrations(ctx, db); err != nil {
		return nil, fmt.Errorf("apply Loom migrations: %w", err)
	}
	journal, err := postgres.OpenJournal(auditDir)
	if err != nil {
		return nil, fmt.Errorf("open authorization journal: %w", err)
	}
	kernel, err := postgres.NewA3A4Store(db, journal)
	if err != nil {
		return nil, fmt.Errorf("create kernel adapter: %w", err)
	}
	epoch, err := recoveryEpoch(auditDir)
	if err != nil {
		return nil, err
	}
	return &Service{db: db, kernel: kernel, blobs: blobs, epoch: epoch, auditDir: auditDir}, nil
}

func (service *Service) Kernel() *postgres.A3A4Store { return service.kernel }
func (service *Service) Database() *sql.DB           { return service.db }

// Principal contains resolved non-secret identity and current ceiling data.
type Principal struct {
	TokenID, OwnerID, AgentID, CredentialID model.ID
	CredentialVersion                       int64
	AgentPermissionVersion                  int64
	Scopes                                  []string
}

func (principal Principal) Allows(scope string) bool {
	index := sort.SearchStrings(principal.Scopes, scope)
	return index < len(principal.Scopes) && principal.Scopes[index] == scope
}

// IssuedPAT returns plaintext exactly once. Persistent rows contain only its
// SHA-256 digest, owner, agent, credential binding, and granted scopes.
type IssuedPAT struct {
	ID     model.ID `json:"id"`
	Owner  model.ID `json:"owner_id"`
	Agent  model.ID `json:"agent_id"`
	Value  string   `json:"token"`
	Scopes []string `json:"scopes"`
}

func (service *Service) IssuePAT(ctx context.Context, ownerID, agentID model.ID, scopes []string) (IssuedPAT, error) {
	for _, id := range []model.ID{ownerID, agentID} {
		if _, err := model.ParseID(string(id)); err != nil {
			return IssuedPAT{}, ErrForbidden
		}
	}
	if len(scopes) == 0 {
		scopes = append([]string(nil), defaultScopes...)
	}
	normalized, err := normalizeScopes(scopes)
	if err != nil {
		return IssuedPAT{}, err
	}
	agentScopes, err := json.Marshal(defaultScopes)
	if err != nil {
		return IssuedPAT{}, err
	}
	if _, err := service.db.ExecContext(ctx, `INSERT INTO hub_agent_permissions(owner_id,agent_id,version,scopes)
VALUES($1,$2,1,$3) ON CONFLICT(owner_id,agent_id) DO NOTHING`, ownerID, agentID, agentScopes); err != nil {
		return IssuedPAT{}, fmt.Errorf("initialize agent MCP permissions: %w", err)
	}
	tokenID, err := model.NewID()
	if err != nil {
		return IssuedPAT{}, fmt.Errorf("generate PAT identity: %w", err)
	}
	credentialID, err := model.NewID()
	if err != nil {
		return IssuedPAT{}, fmt.Errorf("generate credential identity: %w", err)
	}
	var random [32]byte
	if _, err := rand.Read(random[:]); err != nil {
		return IssuedPAT{}, fmt.Errorf("generate PAT: %w", err)
	}
	value := "loom_pat_" + base64.RawURLEncoding.EncodeToString(random[:])
	digest := HashPAT(value)
	credentialScopes := mergeScopes(normalized, kernelScopes)
	_, _, err = service.kernel.SetCredentialCeiling(ctx, postgres.CredentialSpec{
		OwnerID: ownerID, CredentialID: credentialID, SubjectKey: "agent/" + string(agentID),
		Scopes: credentialScopes, Status: "active", ActorID: ownerID, RecoveryEpoch: service.epoch,
	})
	if err != nil {
		return IssuedPAT{}, fmt.Errorf("create PAT ceiling: %w", err)
	}
	rawScopes, err := json.Marshal(normalized)
	if err != nil {
		return IssuedPAT{}, fmt.Errorf("encode PAT scopes: %w", err)
	}
	if _, err := service.db.ExecContext(ctx, `INSERT INTO hub_tokens(owner_id,token_id,agent_id,credential_id,token_hash,scopes)
VALUES($1,$2,$3,$4,$5,$6)`, ownerID, tokenID, agentID, credentialID, digest, rawScopes); err != nil {
		return IssuedPAT{}, fmt.Errorf("save PAT hash: %w", err)
	}
	return IssuedPAT{ID: tokenID, Owner: ownerID, Agent: agentID, Value: value, Scopes: normalized}, nil
}

func HashPAT(value string) string {
	digest := sha256.Sum256([]byte(value))
	return hex.EncodeToString(digest[:])
}

func (service *Service) Authenticate(ctx context.Context, value string) (Principal, error) {
	if value == "" {
		return Principal{}, ErrUnauthorized
	}
	var principal Principal
	var storedScopes, currentScopes, agentScopes []byte
	var status string
	err := service.db.QueryRowContext(ctx, `SELECT t.token_id,t.owner_id,t.agent_id,t.credential_id,c.version,t.scopes,c.scopes,c.status,
COALESCE(p.scopes,c.scopes),COALESCE(p.version,0)
FROM hub_tokens t JOIN credential_ceilings c ON c.owner_id=t.owner_id AND c.credential_id=t.credential_id
LEFT JOIN hub_agent_permissions p ON p.owner_id=t.owner_id AND p.agent_id=t.agent_id
WHERE t.token_hash=$1 AND t.revoked_at IS NULL`, HashPAT(value)).Scan(
		&principal.TokenID, &principal.OwnerID, &principal.AgentID, &principal.CredentialID,
		&principal.CredentialVersion, &storedScopes, &currentScopes, &status, &agentScopes, &principal.AgentPermissionVersion)
	if errors.Is(err, sql.ErrNoRows) || err == nil && status != "active" {
		return Principal{}, ErrUnauthorized
	}
	if err != nil {
		return Principal{}, fmt.Errorf("resolve PAT principal: %w", err)
	}
	var tokenScopes, credentialScopes, permissions []string
	if json.Unmarshal(storedScopes, &tokenScopes) != nil || json.Unmarshal(currentScopes, &credentialScopes) != nil || json.Unmarshal(agentScopes, &permissions) != nil {
		return Principal{}, ErrUnauthorized
	}
	principal.Scopes = intersectScopes(intersectScopes(tokenScopes, credentialScopes), permissions)
	return principal, nil
}

// RevokePAT advances the kernel credential ceiling first, then tombstones the
// external PAT mapping. Either failure mode denies subsequent requests.
func (service *Service) RevokePAT(ctx context.Context, principal Principal) error {
	var scopes []byte
	var version int64
	err := service.db.QueryRowContext(ctx, `SELECT scopes,version FROM credential_ceilings WHERE owner_id=$1 AND credential_id=$2 AND status='active'`, principal.OwnerID, principal.CredentialID).Scan(&scopes, &version)
	if errors.Is(err, sql.ErrNoRows) {
		return ErrUnauthorized
	}
	if err != nil {
		return fmt.Errorf("read credential ceiling: %w", err)
	}
	var parsed []string
	if err := json.Unmarshal(scopes, &parsed); err != nil {
		return fmt.Errorf("decode credential ceiling: %w", err)
	}
	if _, _, err := service.kernel.SetCredentialCeiling(ctx, postgres.CredentialSpec{
		OwnerID: principal.OwnerID, CredentialID: principal.CredentialID,
		SubjectKey: "agent/" + string(principal.AgentID), Scopes: parsed, Status: "revoked",
		ExpectedVersion: version, ActorID: principal.OwnerID, RecoveryEpoch: service.epoch,
	}); err != nil {
		return fmt.Errorf("revoke kernel credential ceiling: %w", err)
	}
	result, err := service.db.ExecContext(ctx, `UPDATE hub_tokens SET revoked_at=clock_timestamp()
WHERE owner_id=$1 AND token_id=$2 AND revoked_at IS NULL`, principal.OwnerID, principal.TokenID)
	if err != nil {
		return fmt.Errorf("revoke PAT mapping: %w", err)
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

// AgentCard is an A2A-style capability declaration. Capabilities are named
// boolean predicates and contain no actor-role field.
type AgentCard struct {
	Name         string          `json:"name"`
	Description  string          `json:"description,omitempty"`
	Skills       []string        `json:"skills,omitempty"`
	Capabilities map[string]bool `json:"capabilities"`
	SlotCapacity int             `json:"slot_capacity,omitempty"`
}

type AgentInstance struct {
	ID             model.ID `json:"instance_id"`
	Generation     int64    `json:"generation"`
	CardVersion    int64    `json:"card_version"`
	ResourceDomain string   `json:"resource_domain"`
}

func (service *Service) RegisterAgent(ctx context.Context, principal Principal, card AgentCard) (AgentInstance, error) {
	if !principal.Allows("agent.register") || strings.TrimSpace(card.Name) == "" || len(card.Name) > 200 || len(card.Capabilities) == 0 || card.SlotCapacity < 0 || card.SlotCapacity > 1024 {
		return AgentInstance{}, ErrForbidden
	}
	for name := range card.Capabilities {
		if strings.TrimSpace(name) == "" || len(name) > 200 {
			return AgentInstance{}, ErrForbidden
		}
	}
	for _, skill := range card.Skills {
		if strings.TrimSpace(skill) == "" || len(skill) > 200 {
			return AgentInstance{}, ErrForbidden
		}
	}
	if card.SlotCapacity == 0 {
		card.SlotCapacity = 1
	}
	if err := service.kernel.RegisterDomain(ctx, principal.OwnerID, resourceDomain(principal.OwnerID), "local-single-node/"+string(principal.OwnerID)); err != nil {
		return AgentInstance{}, fmt.Errorf("register owner resource domain: %w", err)
	}
	capabilities, err := json.Marshal(card.Capabilities)
	if err != nil {
		return AgentInstance{}, err
	}
	skills, err := json.Marshal(card.Skills)
	if err != nil {
		return AgentInstance{}, err
	}
	endpoints, err := json.Marshal([]string{"http-json-v1", "sse-v1"})
	if err != nil {
		return AgentInstance{}, err
	}
	instanceID, err := model.NewID()
	if err != nil {
		return AgentInstance{}, err
	}
	tx, err := service.db.BeginTx(ctx, nil)
	if err != nil {
		return AgentInstance{}, err
	}
	defer func() { _ = tx.Rollback() }()
	var cardVersion int64
	if err := tx.QueryRowContext(ctx, `SELECT current_card_version+1 FROM agents WHERE owner_id=$1 AND agent_id=$2 FOR UPDATE`, principal.OwnerID, principal.AgentID).Scan(&cardVersion); errors.Is(err, sql.ErrNoRows) {
		cardVersion = 1
	} else if err != nil {
		return AgentInstance{}, err
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO agents(owner_id,agent_id,display_name,current_card_version,status)
VALUES($1,$2,$3,$4,'active') ON CONFLICT(owner_id,agent_id) DO UPDATE SET display_name=excluded.display_name,current_card_version=excluded.current_card_version,status='active',updated_at=clock_timestamp()`, principal.OwnerID, principal.AgentID, card.Name, cardVersion); err != nil {
		return AgentInstance{}, fmt.Errorf("save agent identity: %w", err)
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO agent_cards(owner_id,agent_id,card_version,name,description,card_summary,skills,capabilities,slot_capacity,endpoint_capabilities)
VALUES($1,$2,$3,$4,$5,$5,$6,$7,$8,$9)`, principal.OwnerID, principal.AgentID, cardVersion, card.Name, card.Description, skills, capabilities, card.SlotCapacity, endpoints); err != nil {
		return AgentInstance{}, fmt.Errorf("save Agent Card: %w", err)
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO agent_instances(owner_id,agent_id,instance_id,generation,status,resource_domain,expires_at)
VALUES($1,$2,$3,1,'active',$4,clock_timestamp()+$5*interval '1 microsecond')`, principal.OwnerID, principal.AgentID, instanceID, resourceDomain(principal.OwnerID), instanceTTL.Microseconds()); err != nil {
		return AgentInstance{}, fmt.Errorf("register agent instance: %w", err)
	}
	for slot := 0; slot < card.SlotCapacity; slot++ {
		if _, err := tx.ExecContext(ctx, `INSERT INTO physical_slots(owner_id,resource_domain,slot_id,status)
VALUES($1,$2,$3,'free')`, principal.OwnerID, resourceDomain(principal.OwnerID), fmt.Sprintf("%s/%d", instanceID, slot)); err != nil {
			return AgentInstance{}, fmt.Errorf("register physical slot: %w", err)
		}
	}
	if err := tx.Commit(); err != nil {
		return AgentInstance{}, fmt.Errorf("commit Agent Card registration: %w", err)
	}
	return AgentInstance{ID: instanceID, Generation: 1, CardVersion: cardVersion, ResourceDomain: resourceDomain(principal.OwnerID)}, nil
}

func (service *Service) Heartbeat(ctx context.Context, principal Principal, instanceID model.ID, generation int64) error {
	if !principal.Allows("agent.heartbeat") {
		return ErrForbidden
	}
	result, err := service.db.ExecContext(ctx, `UPDATE agent_instances SET expires_at=clock_timestamp()+$5*interval '1 microsecond'
WHERE owner_id=$1 AND agent_id=$2 AND instance_id=$3 AND generation=$4 AND status='active'`, principal.OwnerID, principal.AgentID, instanceID, generation, instanceTTL.Microseconds())
	if err != nil {
		return err
	}
	rows, err := result.RowsAffected()
	if err != nil {
		return err
	}
	if rows != 1 {
		return ErrNotFound
	}
	return nil
}

func (service *Service) DeregisterAgent(ctx context.Context, principal Principal, instanceID model.ID, generation int64) error {
	if !principal.Allows("agent.deregister") {
		return ErrForbidden
	}
	result, err := service.db.ExecContext(ctx, `UPDATE agent_instances SET status='revoked',expires_at=clock_timestamp()
WHERE owner_id=$1 AND agent_id=$2 AND instance_id=$3 AND generation=$4 AND status='active'`, principal.OwnerID, principal.AgentID, instanceID, generation)
	if err != nil {
		return err
	}
	rows, err := result.RowsAffected()
	if err != nil {
		return err
	}
	if rows != 1 {
		return ErrNotFound
	}
	return nil
}

func normalizeScopes(scopes []string) ([]string, error) {
	if len(scopes) == 0 {
		return nil, errors.New("at least one scope is required")
	}
	copyOfScopes := append([]string(nil), scopes...)
	for _, scope := range copyOfScopes {
		if strings.TrimSpace(scope) == "" || strings.TrimSpace(scope) != scope || len(scope) > 100 {
			return nil, errors.New("invalid scope")
		}
	}
	sort.Strings(copyOfScopes)
	for index := 1; index < len(copyOfScopes); index++ {
		if copyOfScopes[index] == copyOfScopes[index-1] {
			return nil, errors.New("duplicate scope")
		}
	}
	return copyOfScopes, nil
}

func mergeScopes(scopes ...[]string) []string {
	set := make(map[string]struct{})
	for _, group := range scopes {
		for _, scope := range group {
			set[scope] = struct{}{}
		}
	}
	result := make([]string, 0, len(set))
	for scope := range set {
		result = append(result, scope)
	}
	sort.Strings(result)
	return result
}

func intersectScopes(left, right []string) []string {
	allowed := make(map[string]struct{}, len(right))
	for _, scope := range right {
		allowed[scope] = struct{}{}
	}
	result := make([]string, 0, len(left))
	for _, scope := range left {
		if _, exists := allowed[scope]; exists {
			result = append(result, scope)
		}
	}
	sort.Strings(result)
	return result
}

func resourceDomain(owner model.ID) string { return "node/" + string(owner) }

func recoveryEpoch(directory string) (string, error) {
	if err := os.MkdirAll(directory, 0o700); err != nil {
		return "", fmt.Errorf("create audit directory: %w", err)
	}
	path := filepath.Join(directory, "recovery-epoch")
	if value, err := os.ReadFile(path); err == nil {
		epoch := strings.TrimSpace(string(value))
		if epoch == "" || strings.ContainsAny(epoch, "\r\n") {
			return "", errors.New("invalid persisted recovery epoch")
		}
		return epoch, nil
	} else if !errors.Is(err, os.ErrNotExist) {
		return "", fmt.Errorf("read recovery epoch: %w", err)
	}
	id, err := model.NewID()
	if err != nil {
		return "", err
	}
	temporary, err := os.CreateTemp(directory, ".recovery-epoch-*")
	if err != nil {
		return "", fmt.Errorf("create recovery epoch: %w", err)
	}
	name := temporary.Name()
	defer func() { _ = os.Remove(name) }()
	if err := temporary.Chmod(0o600); err != nil {
		_ = temporary.Close()
		return "", err
	}
	if _, err := temporary.WriteString(string(id) + "\n"); err != nil {
		_ = temporary.Close()
		return "", err
	}
	if err := temporary.Sync(); err != nil {
		_ = temporary.Close()
		return "", err
	}
	if err := temporary.Close(); err != nil {
		return "", err
	}
	if err := os.Rename(name, path); err != nil {
		if value, readErr := os.ReadFile(path); readErr == nil {
			return strings.TrimSpace(string(value)), nil
		}
		return "", fmt.Errorf("persist recovery epoch: %w", err)
	}
	return string(id), nil
}
