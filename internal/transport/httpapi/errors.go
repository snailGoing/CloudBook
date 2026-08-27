package httpapi

import (
	"errors"
	"net"
	"net/http"

	"github.com/snailGoing/CloudBook/internal/domain"
	shelfsync "github.com/snailGoing/CloudBook/internal/sync"
)

type apiError struct {
	status int
	code   string
}

func classifyError(err error) apiError {
	if _, categorized := shelfsync.StorageSource(err); categorized && shelfsync.StorageRetryable(err) {
		return apiError{status: http.StatusServiceUnavailable, code: "TEMPORARY_UNAVAILABLE"}
	}
	switch {
	case err == nil:
		return apiError{status: http.StatusOK, code: "OK"}
	case errors.Is(err, ErrMissingIdentity), errors.Is(err, ErrMalformedIdentity):
		return apiError{status: http.StatusUnauthorized, code: "UNAUTHORIZED"}
	case errors.Is(err, shelfsync.ErrInvalidPullRequest), errors.Is(err, domain.ErrInvalidUpload), errors.Is(err, domain.ErrInvalidDeviceID), errors.Is(err, domain.ErrDuplicateOperationID):
		return apiError{status: http.StatusBadRequest, code: "INVALID_REQUEST"}
	case errors.Is(err, domain.ErrSyncSessionForbidden):
		return apiError{status: http.StatusForbidden, code: "SYNC_SESSION_FORBIDDEN"}
	case errors.Is(err, domain.ErrCacheVersionStale):
		return apiError{status: http.StatusConflict, code: "CACHE_VER_STALE"}
	case errors.Is(err, domain.ErrSyncBusy):
		return apiError{status: http.StatusConflict, code: "SYNC_BUSY"}
	case errors.Is(err, domain.ErrPageOutOfOrder):
		return apiError{status: http.StatusConflict, code: "PAGE_OUT_OF_ORDER"}
	case errors.Is(err, domain.ErrSyncSessionExpired):
		return apiError{status: http.StatusGone, code: "SYNC_SESSION_EXPIRED"}
	case errors.Is(err, domain.ErrSyncResultTooLarge):
		return apiError{status: http.StatusRequestEntityTooLarge, code: "SYNC_RESULT_TOO_LARGE"}
	case errors.Is(err, domain.ErrCommitUnknown):
		return apiError{status: http.StatusServiceUnavailable, code: "COMMIT_UNKNOWN"}
	case errors.Is(err, domain.ErrSyncSessionCorrupted):
		return apiError{status: http.StatusInternalServerError, code: "SYNC_SESSION_CORRUPTED"}
	case shelfsync.IsTemporary(err), isTemporaryNetworkError(err):
		return apiError{status: http.StatusServiceUnavailable, code: "TEMPORARY_UNAVAILABLE"}
	default:
		return apiError{status: http.StatusInternalServerError, code: "INTERNAL"}
	}
}

func isTemporaryNetworkError(err error) bool {
	var networkError net.Error
	return errors.As(err, &networkError) && (networkError.Timeout() || networkError.Temporary())
}
