// Package domain contains infrastructure-free bookshelf synchronization rules.
package domain

import "errors"

var (
	ErrInvalidUpload        = errors.New("invalid upload request")
	ErrInvalidDeviceID      = errors.New("invalid device ID")
	ErrDuplicateOperationID = errors.New("duplicate operation ID")
	ErrInvalidTimestamp     = errors.New("invalid timestamp")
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
