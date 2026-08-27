// Package sync defines storage contracts shared by sync transport and storage
// implementations.
package sync

import (
	"context"

	"github.com/snailGoing/CloudBook/internal/domain"
	"github.com/snailGoing/CloudBook/internal/routing"
)

// PullRepository initializes a user's sync clock and produces a pull
// projection from the route selected for that user.
type PullRepository interface {
	EnsureAccount(ctx context.Context, route routing.Route, userID uint64) error
	LoadPull(ctx context.Context, route routing.Route, userID uint64, clientVersion *uint64) (domain.PullProjection, error)
}

// UploadRepository persists a normalized upload using the route selected for
// its owner. The repository stays connectionless; the route supplies a writer.
type UploadRepository interface {
	Upload(ctx context.Context, route routing.Route, userID uint64, upload domain.NormalizedUpload) (domain.UploadOutcome, error)
}

// Repository groups the pull and upload methods implemented by the MySQL
// repository.
type Repository interface {
	PullRepository
	UploadRepository
}

// Router selects the generated MySQL route for a user.
type Router interface {
	Route(userID uint64) routing.Route
}

// SessionStore persists only immutable, identity-bound pull pagination state.
type SessionStore interface {
	Create(ctx context.Context, identity domain.Identity, projection domain.PullProjection, pageSize int) (domain.PullPage, error)
	Next(ctx context.Context, identity domain.Identity, syncID string, page int) (domain.PullPage, error)
}
