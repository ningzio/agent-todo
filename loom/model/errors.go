package model

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
)

// ErrorCode is a registered public application error code.
type ErrorCode string

const (
	ErrorInvalidArgument      ErrorCode = "invalid_argument"
	ErrorUnauthenticated      ErrorCode = "unauthenticated"
	ErrorPermissionDenied     ErrorCode = "permission_denied"
	ErrorNotFound             ErrorCode = "not_found"
	ErrorConflict             ErrorCode = "conflict"
	ErrorStaleLease           ErrorCode = "stale_lease"
	ErrorStaleInput           ErrorCode = "stale_input"
	ErrorIdempotencyConflict  ErrorCode = "idempotency_conflict"
	ErrorStaleDispatch        ErrorCode = "stale_dispatch"
	ErrorAlreadyClaimed       ErrorCode = "already_claimed"
	ErrorAuthorizationChanged ErrorCode = "authorization_changed"
	ErrorQuotaExceeded        ErrorCode = "quota_exceeded"
	ErrorUnavailable          ErrorCode = "unavailable"
	ErrorArtifactIntegrity    ErrorCode = "artifact_integrity_error"
	ErrorCursorResetRequired  ErrorCode = "cursor_reset_required"
	ErrorBlocked              ErrorCode = "blocked"
)

// ErrorDefinition fixes the public status and retryability defaults for one code.
// v4.1 §3–7 and P0-1 §2.2 define the classes and inherited names, including
// idempotency_conflict (§6). P0-2b picks the remaining names and retry defaults.
type ErrorDefinition struct {
	Code             ErrorCode
	HTTPStatus       int
	Retryable        bool
	DefaultMessage   string
	PublicDetailKeys []string
}

var errorDefinitions = []ErrorDefinition{
	{Code: ErrorInvalidArgument, HTTPStatus: 400, DefaultMessage: "request is invalid"},
	{Code: ErrorUnauthenticated, HTTPStatus: 401, DefaultMessage: "authentication is required"},
	{Code: ErrorPermissionDenied, HTTPStatus: 403, DefaultMessage: "permission denied"},
	{Code: ErrorNotFound, HTTPStatus: 404, DefaultMessage: "resource not found"},
	{Code: ErrorConflict, HTTPStatus: 409, DefaultMessage: "request conflicts with current state"},
	{Code: ErrorStaleLease, HTTPStatus: 409, DefaultMessage: "execution lease is stale"},
	{Code: ErrorStaleInput, HTTPStatus: 409, DefaultMessage: "input is stale"},
	{Code: ErrorIdempotencyConflict, HTTPStatus: 409, DefaultMessage: "idempotency key conflicts with a prior request"},
	{Code: ErrorStaleDispatch, HTTPStatus: 409, DefaultMessage: "dispatch is stale"},
	{Code: ErrorAlreadyClaimed, HTTPStatus: 409, DefaultMessage: "dispatch is already claimed"},
	{Code: ErrorAuthorizationChanged, HTTPStatus: 403, DefaultMessage: "authorization changed"},
	{Code: ErrorQuotaExceeded, HTTPStatus: 429, DefaultMessage: "quota is exceeded", PublicDetailKeys: []string{"limit", "retry_after_seconds"}},
	{Code: ErrorUnavailable, HTTPStatus: 503, Retryable: true, DefaultMessage: "service is temporarily unavailable", PublicDetailKeys: []string{"retry_after_seconds"}},
	// Default to the stored-copy status. Uploads use ArtifactIntegrityDefinition.
	{Code: ErrorArtifactIntegrity, HTTPStatus: 409, DefaultMessage: "artifact integrity check failed"},
	{Code: ErrorCursorResetRequired, HTTPStatus: 409, DefaultMessage: "cursor must be reset from a current snapshot"},
	{Code: ErrorBlocked, HTTPStatus: 409, DefaultMessage: "operation requires reconciliation"},
}

var (
	// ErrUnknownErrorCode marks a code absent from the frozen registry.
	ErrUnknownErrorCode = errors.New("unknown application error code")
	// ErrInvalidErrorEnvelope marks a non-canonical or unsafe error envelope.
	ErrInvalidErrorEnvelope = errors.New("invalid application error envelope")
)

// ErrorDefinitions returns a defensive copy in stable registry order.
func ErrorDefinitions() []ErrorDefinition {
	definitions := make([]ErrorDefinition, len(errorDefinitions))
	for index, definition := range errorDefinitions {
		definitions[index] = definition
		definitions[index].PublicDetailKeys = append([]string(nil), definition.PublicDetailKeys...)
	}
	return definitions
}

// LookupErrorDefinition finds a registered code and returns a defensive copy.
func LookupErrorDefinition(code ErrorCode) (ErrorDefinition, bool) {
	for _, definition := range errorDefinitions {
		if definition.Code == code {
			definition.PublicDetailKeys = append([]string(nil), definition.PublicDetailKeys...)
			return definition, true
		}
	}
	return ErrorDefinition{}, false
}

// ArtifactIntegrityFailure describes a validation finding, local to the caller.
// The phase and the checked values stay out of the public error envelope.
type ArtifactIntegrityFailure uint8

const (
	UploadDigestMismatch ArtifactIntegrityFailure = iota + 1
	UploadLengthMismatch
	StoredCopyCorrupt
)

// ArtifactIntegrityDefinition selects the HTTP status without splitting the
// registered code (v4.1 §3/§7, P0-1 §2.2). Malformed parameters are handled
// separately as invalid_argument before integrity checks.
func ArtifactIntegrityDefinition(failure ArtifactIntegrityFailure) (ErrorDefinition, bool) {
	definition, ok := LookupErrorDefinition(ErrorArtifactIntegrity)
	if !ok {
		return ErrorDefinition{}, false
	}
	switch failure {
	case UploadDigestMismatch, UploadLengthMismatch:
		definition.HTTPStatus = 400
	case StoredCopyCorrupt:
		// Use the registry default.
	default:
		return ErrorDefinition{}, false
	}
	return definition, true
}

// ValidateErrorRegistry checks uniqueness, status classes and retryability presence.
func ValidateErrorRegistry() error {
	seen := make(map[ErrorCode]struct{}, len(errorDefinitions))
	for _, definition := range errorDefinitions {
		if strings.TrimSpace(string(definition.Code)) == "" {
			return errors.New("error registry contains an empty code")
		}
		if _, exists := seen[definition.Code]; exists {
			return fmt.Errorf("duplicate error code %q", definition.Code)
		}
		seen[definition.Code] = struct{}{}
		if definition.HTTPStatus < 400 || definition.HTTPStatus > 599 {
			return fmt.Errorf("error code %q has invalid HTTP status %d", definition.Code, definition.HTTPStatus)
		}
		if strings.TrimSpace(definition.DefaultMessage) == "" {
			return fmt.Errorf("error code %q has no public default message", definition.Code)
		}
	}
	return nil
}

// AppError is the structured, transport-neutral public error envelope.
// Details are filtered through the registry, and hidden-scope not_found responses
// always use one generic message with no details per v4.1 §7 and P0-1 §2.2.
type AppError struct {
	Code      ErrorCode      `json:"code"`
	Message   string         `json:"message"`
	Retryable bool           `json:"retryable"`
	TraceID   string         `json:"trace_id"`
	Details   map[string]any `json:"details,omitempty"`
}

// NewAppError constructs an envelope from registry defaults and public details only.
func NewAppError(code ErrorCode, traceID string, details map[string]any) (AppError, error) {
	definition, ok := LookupErrorDefinition(code)
	if !ok {
		return AppError{}, fmt.Errorf("%w: %q", ErrUnknownErrorCode, code)
	}
	return AppError{
		Code:      definition.Code,
		Message:   definition.DefaultMessage,
		Retryable: definition.Retryable,
		TraceID:   traceID,
		Details:   filterPublicDetails(definition, details),
	}, nil
}

func filterPublicDetails(definition ErrorDefinition, details map[string]any) map[string]any {
	if definition.Code == ErrorNotFound || len(details) == 0 || len(definition.PublicDetailKeys) == 0 {
		return nil
	}
	allowed := make(map[string]struct{}, len(definition.PublicDetailKeys))
	for _, key := range definition.PublicDetailKeys {
		allowed[key] = struct{}{}
	}
	filtered := make(map[string]any)
	for key, value := range details {
		if _, ok := allowed[key]; ok {
			if number, ok := publicNonnegativeInteger(value); ok {
				filtered[key] = number
			}
		}
	}
	if len(filtered) == 0 {
		return nil
	}
	return filtered
}

func publicNonnegativeInteger(value any) (int64, bool) {
	switch number := value.(type) {
	case int:
		return int64(number), number >= 0
	case int8:
		return int64(number), number >= 0
	case int16:
		return int64(number), number >= 0
	case int32:
		return int64(number), number >= 0
	case int64:
		return number, number >= 0
	case uint:
		if uint64(number) <= uint64(^uint64(0)>>1) {
			return int64(number), true
		}
	case uint8:
		return int64(number), true
	case uint16:
		return int64(number), true
	case uint32:
		return int64(number), true
	case uint64:
		if number <= uint64(^uint64(0)>>1) {
			return int64(number), true
		}
	case json.Number:
		parsed, err := strconv.ParseInt(string(number), 10, 64)
		if err == nil && parsed >= 0 {
			return parsed, true
		}
	}
	return 0, false
}

// Error returns the safe public code and message without exposing details.
func (appError AppError) Error() string {
	definition, ok := LookupErrorDefinition(appError.Code)
	if !ok {
		return ErrUnknownErrorCode.Error()
	}
	return string(definition.Code) + ": " + definition.DefaultMessage
}

// MarshalJSON canonicalizes registered defaults and removes non-public details.
func (appError AppError) MarshalJSON() ([]byte, error) {
	definition, ok := LookupErrorDefinition(appError.Code)
	if !ok {
		return nil, fmt.Errorf("%w: %q", ErrUnknownErrorCode, appError.Code)
	}
	type wireError AppError
	appError.Message = definition.DefaultMessage
	appError.Retryable = definition.Retryable
	appError.Details = filterPublicDetails(definition, appError.Details)
	return json.Marshal(wireError(appError))
}

// UnmarshalJSON accepts only registered codes and canonical registry defaults.
func (appError *AppError) UnmarshalJSON(data []byte) error {
	var decoded struct {
		Code      *ErrorCode                 `json:"code"`
		Message   *string                    `json:"message"`
		Retryable *bool                      `json:"retryable"`
		TraceID   *string                    `json:"trace_id"`
		Details   map[string]json.RawMessage `json:"details"`
	}
	if err := json.Unmarshal(data, &decoded); err != nil {
		return fmt.Errorf("%w: malformed JSON", ErrInvalidErrorEnvelope)
	}
	if decoded.Code == nil || decoded.Message == nil || decoded.Retryable == nil || decoded.TraceID == nil {
		return ErrInvalidErrorEnvelope
	}
	definition, ok := LookupErrorDefinition(*decoded.Code)
	if !ok {
		return fmt.Errorf("%w: %q", ErrUnknownErrorCode, *decoded.Code)
	}
	if *decoded.Message != definition.DefaultMessage || *decoded.Retryable != definition.Retryable {
		return ErrInvalidErrorEnvelope
	}
	publicDetails := make(map[string]any, len(decoded.Details))
	for key, raw := range decoded.Details {
		decoder := json.NewDecoder(bytes.NewReader(raw))
		decoder.UseNumber()
		var value any
		if err := decoder.Decode(&value); err == nil {
			publicDetails[key] = value
		}
	}
	*appError = AppError{
		Code:      *decoded.Code,
		Message:   definition.DefaultMessage,
		Retryable: definition.Retryable,
		TraceID:   *decoded.TraceID,
		Details:   filterPublicDetails(definition, publicDetails),
	}
	return nil
}
