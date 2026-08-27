// Package httpapi exposes the bookshelf synchronization HTTP contract.
package httpapi

import (
	"errors"
	"fmt"
	"net/http"
	"strconv"

	"github.com/snailGoing/CloudBook/internal/domain"
)

var (
	ErrMissingIdentity   = errors.New("missing identity")
	ErrMalformedIdentity = errors.New("malformed identity")
)

// IdentityProvider obtains a verified sync identity from an HTTP request.
type IdentityProvider interface {
	Identity(*http.Request) (domain.Identity, error)
}

type headerIdentityProvider struct{ trusted bool }

// NewIdentityProvider creates a provider that reads development headers only
// when trustedHeaders was explicitly enabled by validated process config.
func NewIdentityProvider(trustedHeaders bool) IdentityProvider {
	return headerIdentityProvider{trusted: trustedHeaders}
}

// NewTrustedHeaderIdentityProvider is intended only for development and tests.
func NewTrustedHeaderIdentityProvider() IdentityProvider {
	return NewIdentityProvider(true)
}

func (provider headerIdentityProvider) Identity(request *http.Request) (domain.Identity, error) {
	if !provider.trusted {
		return domain.Identity{}, ErrMissingIdentity
	}
	userText := request.Header.Get("X-User-ID")
	deviceID := request.Header.Get("X-Device-ID")
	if userText == "" || deviceID == "" {
		return domain.Identity{}, ErrMissingIdentity
	}
	userID, err := parseDecimalUint64(userText)
	if err != nil {
		return domain.Identity{}, fmt.Errorf("%w: user ID", ErrMalformedIdentity)
	}
	if !isCanonicalUUID(deviceID) {
		return domain.Identity{}, fmt.Errorf("%w: device ID", ErrMalformedIdentity)
	}
	return domain.Identity{UserID: userID, DeviceID: deviceID}, nil
}

func parseDecimalUint64(value string) (uint64, error) {
	if value == "" || (len(value) > 1 && value[0] == '0') {
		return 0, errors.New("non-canonical unsigned integer")
	}
	for _, character := range value {
		if character < '0' || character > '9' {
			return 0, errors.New("non-decimal unsigned integer")
		}
	}
	return strconv.ParseUint(value, 10, 64)
}

func isCanonicalUUID(value string) bool {
	if len(value) != 36 {
		return false
	}
	for index := range value {
		if index == 8 || index == 13 || index == 18 || index == 23 {
			if value[index] != '-' {
				return false
			}
			continue
		}
		if !((value[index] >= '0' && value[index] <= '9') || (value[index] >= 'a' && value[index] <= 'f')) {
			return false
		}
	}
	return true
}
