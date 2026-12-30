package model

// ID is an application-generated identifier used by the Loom kernel.
type ID string

// Revision is a monotonically increasing object revision.
type Revision int64

// Version is a monotonically increasing value version.
type Version int64

// Fence is a monotonically increasing execution fence.
type Fence int64

// RecoveryEpoch identifies a recovery generation.
type RecoveryEpoch string
