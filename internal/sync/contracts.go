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
