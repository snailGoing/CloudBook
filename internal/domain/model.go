// Package domain contains infrastructure-free bookshelf synchronization rules.
package domain

import (
	"errors"
	"time"
)

var (
	ErrInvalidUpload        = errors.New("invalid upload request")
	ErrInvalidDeviceID      = errors.New("invalid device ID")
	ErrDuplicateOperationID = errors.New("duplicate operation ID")
	ErrInvalidTimestamp     = errors.New("invalid timestamp")
	ErrCacheVersionStale    = errors.New("cache version stale")
	ErrSyncBusy             = errors.New("sync busy")
	ErrCommitUnknown        = errors.New("commit result unknown")
	ErrSyncSessionExpired   = errors.New("sync session expired")
	ErrSyncSessionForbidden = errors.New("sync session forbidden")
	ErrSyncSessionCorrupted = errors.New("sync session corrupted")
	ErrPageOutOfOrder       = errors.New("page out of order")
	ErrSyncResultTooLarge   = errors.New("sync result too large")
)

// OperationType identifies the part of a bookshelf state an upload item changes.
type OperationType string

const (
	Add            OperationType = "ADD"
	Remove         OperationType = "REMOVE"
	UpdateProgress OperationType = "UPDATE_PROGRESS"
)

// ItemStatus is the durable per-item outcome returned to an upload client.
type ItemStatus string

const (
	AppliedClientWins ItemStatus = "APPLIED_CLIENT_WINS"
	MergedServerWins  ItemStatus = "MERGED_SERVER_WINS"
	NoChange          ItemStatus = "NO_CHANGE"
	InvalidTimestamp  ItemStatus = "INVALID_TIMESTAMP"
	InvalidPosition   ItemStatus = "INVALID_POSITION"
)

// UploadRequest is the API-neutral input to upload normalization.
type UploadRequest struct {
	CacheVersion uint64
	DeviceID     string
	ClientNowMS  int64
	Items        []UploadItem
}

// UploadItem is a client operation before timestamp correction and validation.
type UploadItem struct {
	OpID        string
	BookID      uint64
	Type        OperationType
	ChangedAtMS int64

	BookName string
	Author   string
	CoverURI string

	ChapterID      uint64
	ChapterOrder   uint32
	ContentVersion uint64
	AnchorID       string
	AnchorOffset   uint32
	PercentBP      uint16
}

// NormalizedUpload contains only mergeable items plus per-item validation
// results. OriginalIndex preserves the request ordering across both groups.
type NormalizedUpload struct {
	CacheVersion uint64
	DeviceID     string
	ReceivedAtMS int64
	Items        []NormalizedItem
	Results      []ItemResult
}

// NormalizedItem is an upload item whose client timestamp has been corrected.
type NormalizedItem struct {
	OriginalIndex        int
	OpID                 string
	BookID               uint64
	Type                 OperationType
	EffectiveChangedAtMS int64

	BookName string
	Author   string
	CoverURI string

	ChapterID      uint64
	ChapterOrder   uint32
	ContentVersion uint64
	AnchorID       string
	AnchorOffset   uint32
	PercentBP      uint16
}

// BookState is the complete mutable state for one book. A false HasProgress
// distinguishes a newly added book from a valid zero-percent reading position.
type BookState struct {
	BookID   uint64
	BookName string
	Author   string
	CoverURI string
	OnShelf  bool

	AddedAtMS    int64
	RemovedAtMS  int64
	LastReadAtMS int64

	HasProgress       bool
	ChapterID         uint64
	ChapterOrder      uint32
	ContentVersion    uint64
	AnchorID          string
	AnchorOffset      uint32
	PercentBP         uint16
	LastOpType        OperationType
	LastChangedAtMS   int64
	LastDeviceID      string
	LastChangeVersion uint64
}

// ItemResult is a response item. OriginalIndex is retained internally so
// callers can return mixed validation and merge results in request order.
type ItemResult struct {
	OriginalIndex int `json:"-"`
	OpID          string
	Status        ItemStatus
}

// MergeOutcome contains per-request item outcomes and the final changed state
// for each affected book. The storage layer assigns one shared change version.
type MergeOutcome struct {
	Results []ItemResult
	Changed []BookState
}

// UploadOutcome is returned only after the upload transaction commits.
type UploadOutcome struct {
	CacheVersion  uint64
	ChangedStates int
	Results       []ItemResult
}

// UUID is the binary UUID representation shared by MySQL and event publishers.
type UUID [16]byte

// OutboxEvent is a leased event ready for publication. Payload contains a
// redacted state-change summary and never contains book metadata or position.
type OutboxEvent struct {
	EventID        UUID
	SlotID         uint16
	UserID         uint64
	CacheVersion   uint64
	TraceID        UUID
	SourceDeviceID UUID
	Payload        []byte
	RetryCount     uint16
	AvailableAt    time.Time
	CreatedAt      time.Time
	ClaimToken     UUID
}

// SyncMode describes whether a pull is a full state projection or an
// incremental projection from a client cache version.
type SyncMode string

const (
	SyncFull  SyncMode = "FULL"
	SyncDelta SyncMode = "DELTA"
)

// PullProjection is the fully materialized, consistently read result of a
// bookshelf pull before it is divided into response pages.
type PullProjection struct {
	Mode          SyncMode
	TargetVersion uint64
	States        []BookState
}

// Identity identifies the authenticated user and device that own a sync
// session. The transport layer validates its values before calling storage.
type Identity struct {
	UserID   uint64
	DeviceID string
}

// PullPagePayload is the immutable data encoded into each Redis session page.
type PullPagePayload struct {
	Mode  SyncMode
	Items []BookState
}

// PullPage is one client-visible part of a pull projection. CacheVersion is
// present only on the final page, where the client can safely commit it.
type PullPage struct {
	SyncID       string
	Page         int
	Mode         SyncMode
	Items        []BookState
	NextPage     *int
	CacheVersion *uint64
	SessionBytes int
}
