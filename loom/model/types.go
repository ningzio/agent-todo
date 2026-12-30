package model

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
)

var (
	// ErrInvalidID is returned when an ID is not a canonical lowercase UUIDv4.
	ErrInvalidID = errors.New("invalid UUIDv4 ID")
	// ErrInvalidWireInteger is returned when a bigint wire value is not canonical.
	ErrInvalidWireInteger = errors.New("invalid bigint wire value")
)

// ID is an application-generated UUIDv4 used for internal Loom identifiers.
// The lowercase, hyphenated UUIDv4 spelling is the P0-2 draft selected from
// v4.1 §5–6 and P0-1 §2.1.
type ID string

// NewID creates a canonical lowercase UUIDv4 using only the Go standard library.
func NewID() (ID, error) {
	var value [16]byte
	if _, err := rand.Read(value[:]); err != nil {
		return "", fmt.Errorf("generate UUIDv4: %w", err)
	}
	value[6] = value[6]&0x0f | 0x40
	value[8] = value[8]&0x3f | 0x80
	var encoded [36]byte
	hex.Encode(encoded[0:8], value[0:4])
	encoded[8] = '-'
	hex.Encode(encoded[9:13], value[4:6])
	encoded[13] = '-'
	hex.Encode(encoded[14:18], value[6:8])
	encoded[18] = '-'
	hex.Encode(encoded[19:23], value[8:10])
	encoded[23] = '-'
	hex.Encode(encoded[24:36], value[10:16])
	return ID(encoded[:]), nil
}

// ParseID validates the canonical lowercase UUIDv4 spelling selected for P0-2.
func ParseID(value string) (ID, error) {
	if len(value) != 36 || value[8] != '-' || value[13] != '-' || value[18] != '-' || value[23] != '-' {
		return "", ErrInvalidID
	}
	for index, char := range value {
		if index == 8 || index == 13 || index == 18 || index == 23 {
			continue
		}
		isLowerHex := char >= '0' && char <= '9' || char >= 'a' && char <= 'f'
		if !isLowerHex {
			return "", ErrInvalidID
		}
	}
	if value[14] != '4' || !strings.ContainsRune("89ab", rune(value[19])) {
		return "", ErrInvalidID
	}
	return ID(value), nil
}

// MarshalJSON keeps IDs as JSON strings and rejects invalid values.
func (id ID) MarshalJSON() ([]byte, error) {
	if _, err := ParseID(string(id)); err != nil {
		return nil, err
	}
	return json.Marshal(string(id))
}

// UnmarshalJSON validates the canonical UUIDv4 ID representation.
func (id *ID) UnmarshalJSON(data []byte) error {
	var raw string
	if err := json.Unmarshal(data, &raw); err != nil {
		return fmt.Errorf("ID must be a JSON string: %w", err)
	}
	parsed, err := ParseID(raw)
	if err != nil {
		return err
	}
	*id = parsed
	return nil
}

// Revision is a non-negative, monotonically increasing object revision.
// Its wire spelling is a canonical decimal JSON string per P0-1 §2.1.
type Revision int64

// Version is a non-negative monotonically increasing value version.
// Its wire spelling is a canonical decimal JSON string per P0-1 §2.1.
type Version int64

// Fence is a non-negative execution fence. Zero is representable for an
// unissued value, while domain operations decide when a positive fence is required.
type Fence int64

// Generation is a non-negative execution generation encoded as a JSON string,
// following the draft string encoding in v4.1 §7 and P0-1 §2.1.
type Generation int64

// Counter is a non-negative sequence/counter encoded as a JSON string per P0-1 §2.1.
type Counter int64

func marshalWireInteger(value int64) ([]byte, error) {
	if value < 0 {
		return nil, ErrInvalidWireInteger
	}
	return json.Marshal(strconv.FormatInt(value, 10))
}

func unmarshalWireInteger(data []byte) (int64, error) {
	var raw string
	if err := json.Unmarshal(data, &raw); err != nil {
		return 0, ErrInvalidWireInteger
	}
	value, err := strconv.ParseInt(raw, 10, 64)
	if err != nil || value < 0 || strconv.FormatInt(value, 10) != raw {
		return 0, ErrInvalidWireInteger
	}
	return value, nil
}

// ParseRevision parses a canonical non-negative decimal string in bigint range.
func ParseRevision(raw string) (Revision, error) {
	value, err := unmarshalWireInteger([]byte(strconv.Quote(raw)))
	return Revision(value), err
}

// ParseVersion parses a canonical non-negative decimal string in bigint range.
func ParseVersion(raw string) (Version, error) {
	value, err := unmarshalWireInteger([]byte(strconv.Quote(raw)))
	return Version(value), err
}

// ParseFence parses a canonical non-negative decimal string in bigint range.
func ParseFence(raw string) (Fence, error) {
	value, err := unmarshalWireInteger([]byte(strconv.Quote(raw)))
	return Fence(value), err
}

// ParseGeneration parses a canonical non-negative decimal string in bigint range.
func ParseGeneration(raw string) (Generation, error) {
	value, err := unmarshalWireInteger([]byte(strconv.Quote(raw)))
	return Generation(value), err
}

// ParseCounter parses a canonical non-negative decimal string in bigint range.
func ParseCounter(raw string) (Counter, error) {
	value, err := unmarshalWireInteger([]byte(strconv.Quote(raw)))
	return Counter(value), err
}

func (value Revision) MarshalJSON() ([]byte, error)   { return marshalWireInteger(int64(value)) }
func (value Version) MarshalJSON() ([]byte, error)    { return marshalWireInteger(int64(value)) }
func (value Fence) MarshalJSON() ([]byte, error)      { return marshalWireInteger(int64(value)) }
func (value Generation) MarshalJSON() ([]byte, error) { return marshalWireInteger(int64(value)) }
func (value Counter) MarshalJSON() ([]byte, error)    { return marshalWireInteger(int64(value)) }

func (value *Revision) UnmarshalJSON(data []byte) error {
	parsed, err := unmarshalWireInteger(data)
	*value = Revision(parsed)
	return err
}

func (value *Version) UnmarshalJSON(data []byte) error {
	parsed, err := unmarshalWireInteger(data)
	*value = Version(parsed)
	return err
}

func (value *Fence) UnmarshalJSON(data []byte) error {
	parsed, err := unmarshalWireInteger(data)
	*value = Fence(parsed)
	return err
}

func (value *Generation) UnmarshalJSON(data []byte) error {
	parsed, err := unmarshalWireInteger(data)
	*value = Generation(parsed)
	return err
}

func (value *Counter) UnmarshalJSON(data []byte) error {
	parsed, err := unmarshalWireInteger(data)
	*value = Counter(parsed)
	return err
}

// RecoveryEpoch identifies a recovery generation allocated outside the restored
// database. Its wire value is intentionally opaque per v4.1 §6 and P0-1 §2.1.
type RecoveryEpoch string

// Cursor is an opaque event cursor. Its endpoint-specific encoding remains outside
// this model value, while JSON always preserves the string form per P0-1 §2.1.
type Cursor string

// FenceRef binds a write to one workflow/task generation, attempt, fence and recovery epoch.
// This is the immutable execution reference described by v4.1 §4 and P0-1 §2.1.
type FenceRef struct {
	WorkflowID    ID            `json:"workflow_id"`
	TaskID        ID            `json:"task_id"`
	Generation    Generation    `json:"generation"`
	AttemptID     ID            `json:"attempt_id"`
	Fence         Fence         `json:"fence"`
	RecoveryEpoch RecoveryEpoch `json:"recovery_epoch"`
}
