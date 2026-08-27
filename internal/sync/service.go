// Package sync orchestrates routed bookshelf pull and upload use cases.
package sync

import (
	"context"
	"database/sql/driver"
	"errors"
	"net"
	"time"

	"github.com/snailGoing/CloudBook/internal/domain"
)

var ErrInvalidPullRequest = errors.New("invalid pull request")

// InfrastructureSource identifies the external storage boundary that failed.
type InfrastructureSource string

const (
	MySQL InfrastructureSource = "mysql"
	Redis InfrastructureSource = "redis"
)

type temporaryError struct{ cause error }

func (err temporaryError) Error() string { return err.cause.Error() }
func (err temporaryError) Unwrap() error { return err.cause }

type storageError struct {
	source    InfrastructureSource
	retryable bool
	cause     error
}

func (err *storageError) Error() string {
	return string(err.source) + " storage failure: " + err.cause.Error()
}
func (err *storageError) Unwrap() error { return err.cause }

// Temporary marks an infrastructure failure as retryable at the transport
// boundary without tying the service to a particular MySQL or Redis client.
func Temporary(err error) error {
	if err == nil {
		return nil
	}
	return temporaryError{cause: err}
}

// StorageSource reports the external storage boundary of a categorized error.
func StorageSource(err error) (InfrastructureSource, bool) {
	var storage *storageError
	if !errors.As(err, &storage) {
		return "", false
	}
	return storage.source, true
}

// StorageRetryable reports whether a categorized storage failure has evidence
// that retrying the dependency may succeed.
func StorageRetryable(err error) bool {
	var storage *storageError
	return errors.As(err, &storage) && storage.retryable
}

func storageFailure(source InfrastructureSource, err error) error {
	if err == nil || isDomainError(err) {
		return err
	}
	return &storageError{source: source, retryable: retryableStorageError(err), cause: err}
}

func retryableStorageError(err error) bool {
	if IsTemporary(err) || errors.Is(err, driver.ErrBadConn) {
		return true
	}
	var networkError net.Error
	return errors.As(err, &networkError) && (networkError.Timeout() || networkError.Temporary())
}

func isDomainError(err error) bool {
	for _, stable := range []error{
		domain.ErrInvalidUpload,
		domain.ErrInvalidDeviceID,
		domain.ErrDuplicateOperationID,
		domain.ErrInvalidTimestamp,
		domain.ErrCacheVersionStale,
		domain.ErrSyncBusy,
		domain.ErrCommitUnknown,
		domain.ErrSyncSessionExpired,
		domain.ErrSyncSessionForbidden,
		domain.ErrSyncSessionCorrupted,
		domain.ErrPageOutOfOrder,
		domain.ErrSyncResultTooLarge,
	} {
		if errors.Is(err, stable) {
			return true
		}
	}
	return false
}

// IsTemporary reports whether an error was explicitly marked retryable.
func IsTemporary(err error) bool {
	var temporary temporaryError
	return errors.As(err, &temporary)
}

// PullRequest is the API-neutral pull input. A non-empty SyncID identifies a
// subsequent page; otherwise this is a first-page request.
type PullRequest struct {
	Page         int
	Limit        int
	CacheVersion *uint64
	SyncID       string
}

// Service coordinates routing, durable storage, session paging, and domain
// normalization without owning infrastructure connections.
type Service struct {
	router     Router
	repository Repository
	sessions   SessionStore
	now        func() time.Time
}

// Option changes a Service dependency for production wiring or focused tests.
type Option func(*Service)

// WithClock supplies the server receive time used for upload normalization.
func WithClock(now func() time.Time) Option {
	return func(service *Service) {
		if now != nil {
			service.now = now
		}
	}
}

// NewService builds a transport-neutral sync use-case service.
func NewService(router Router, repository Repository, sessions SessionStore, options ...Option) *Service {
	service := &Service{router: router, repository: repository, sessions: sessions, now: time.Now}
	for _, option := range options {
		option(service)
	}
	return service
}

// Pull returns either a complete first-page projection or an identity-bound
// session page. Redis is only used when the projection exceeds the page limit.
func (s *Service) Pull(ctx context.Context, identity domain.Identity, request PullRequest) (domain.PullPage, error) {
	if request.SyncID != "" {
		if request.Page < 2 || request.Limit != 0 || request.CacheVersion != nil {
			return domain.PullPage{}, ErrInvalidPullRequest
		}
		page, err := s.sessions.Next(ctx, identity, request.SyncID, request.Page)
		return page, storageFailure(Redis, err)
	}
	if request.Page != 1 || request.Limit < 1 || request.Limit > 200 {
		return domain.PullPage{}, ErrInvalidPullRequest
	}

	route := s.router.Route(identity.UserID)
	if err := s.repository.EnsureAccount(ctx, route, identity.UserID); err != nil {
		return domain.PullPage{}, storageFailure(MySQL, err)
	}
	projection, err := s.repository.LoadPull(ctx, route, identity.UserID, request.CacheVersion)
	if err != nil {
		return domain.PullPage{}, storageFailure(MySQL, err)
	}
	if len(projection.States) > request.Limit {
		page, err := s.sessions.Create(ctx, identity, projection, request.Limit)
		return page, storageFailure(Redis, err)
	}
	version := projection.TargetVersion
	return domain.PullPage{
		Page:         1,
		Mode:         projection.Mode,
		Items:        append([]domain.BookState(nil), projection.States...),
		CacheVersion: &version,
	}, nil
}

// Upload captures one server receive time, normalizes outside storage
// transactions, and writes through the route selected for the identity owner.
func (s *Service) Upload(ctx context.Context, identity domain.Identity, request domain.UploadRequest) (domain.UploadOutcome, error) {
	normalized, err := domain.NormalizeUpload(request, s.now())
	if err != nil {
		return domain.UploadOutcome{}, err
	}
	route := s.router.Route(identity.UserID)
	if err := s.repository.EnsureAccount(ctx, route, identity.UserID); err != nil {
		return domain.UploadOutcome{}, storageFailure(MySQL, err)
	}
	outcome, err := s.repository.Upload(ctx, route, identity.UserID, normalized)
	return outcome, storageFailure(MySQL, err)
}
