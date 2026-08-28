package redis

import (
	"context"
	"crypto/rand"
	_ "embed"
	"encoding/hex"
	"fmt"
	"strconv"
	"time"

	"github.com/snailGoing/CloudBook/internal/domain"
	"github.com/snailGoing/CloudBook/internal/routing"
	redisclient "github.com/redis/go-redis/v9"
)

const (
	SessionTTL      = 5 * time.Minute
	MaxSessionBytes = 4 << 20
	MaxPageItems    = 200
)

//go:embed pull_next_page.lua
var pullNextPageScript string

// Store creates and serves immutable Redis-backed pull sessions.
type Store struct {
	client   redisclient.UniversalClient
	nextPage *redisclient.Script
}

// New returns a session store that uses client for all session operations.
func New(client redisclient.UniversalClient) *Store {
	return &Store{client: client, nextPage: redisclient.NewScript(pullNextPageScript)}
}

// Create encodes every page before atomically persisting the complete session.
func (s *Store) Create(ctx context.Context, identity domain.Identity, projection domain.PullProjection, pageSize int) (domain.PullPage, error) {
	if s.client == nil {
		return domain.PullPage{}, fmt.Errorf("create pull session: nil redis client")
	}
	if pageSize < 1 || pageSize > MaxPageItems {
		return domain.PullPage{}, fmt.Errorf("create pull session: page size must be 1 through %d", MaxPageItems)
	}

	pages := splitProjection(projection, pageSize)
	encoded := make([][]byte, len(pages))
	total := 0
	for i, payload := range pages {
		page, err := EncodePage(payload)
		if err != nil {
			return domain.PullPage{}, err
		}
		total += len(page)
		if total > MaxSessionBytes {
			return domain.PullPage{}, domain.ErrSyncResultTooLarge
		}
		encoded[i] = page
	}

	syncID, err := newSyncID()
	if err != nil {
		return domain.PullPage{}, fmt.Errorf("create pull session ID: %w", err)
	}
	key := sessionKey(identity.UserID, syncID)
	fields := map[string]any{
		"user_id":          strconv.FormatUint(identity.UserID, 10),
		"device_id":        identity.DeviceID,
		"target_version":   strconv.FormatUint(projection.TargetVersion, 10),
		"mode":             string(projection.Mode),
		"page_count":       strconv.Itoa(len(encoded)),
		"last_served_page": "1",
	}
	for i, page := range encoded {
		fields[pageField(i+1)] = page
	}

	if _, err := s.client.TxPipelined(ctx, func(pipe redisclient.Pipeliner) error {
		pipe.HSet(ctx, key, fields)
		pipe.PExpire(ctx, key, SessionTTL)
		return nil
	}); err != nil {
		return domain.PullPage{}, fmt.Errorf("create pull session: %w", err)
	}
	first := makePage(syncID, 1, pages[0], len(pages), projection.TargetVersion)
	first.SessionBytes = total
	return first, nil
}

// Next advances a session by one page, or returns the immediately previous
// page again. Session TTL is intentionally never touched here.
func (s *Store) Next(ctx context.Context, identity domain.Identity, syncID string, page int) (domain.PullPage, error) {
	if s.client == nil {
		return domain.PullPage{}, fmt.Errorf("read pull session: nil redis client")
	}
	result, err := s.nextPage.Run(ctx, s.client, []string{sessionKey(identity.UserID, syncID)},
		strconv.FormatUint(identity.UserID, 10), identity.DeviceID, strconv.Itoa(page)).Result()
	if err != nil {
		return domain.PullPage{}, fmt.Errorf("read pull session: %w", err)
	}
	return parseNextPageResult(result, syncID, page)
}

func splitProjection(projection domain.PullProjection, pageSize int) []domain.PullPagePayload {
	count := (len(projection.States) + pageSize - 1) / pageSize
	if count == 0 {
		count = 1
	}
	pages := make([]domain.PullPagePayload, count)
	for i := range pages {
		start := i * pageSize
		end := start + pageSize
		if end > len(projection.States) {
			end = len(projection.States)
		}
		items := append([]domain.BookState(nil), projection.States[start:end]...)
		pages[i] = domain.PullPagePayload{Mode: projection.Mode, Items: items}
	}
	return pages
}

func newSyncID() (string, error) {
	var value [16]byte
	if _, err := rand.Read(value[:]); err != nil {
		return "", err
	}
	return hex.EncodeToString(value[:]), nil
}

func sessionKey(userID uint64, syncID string) string {
	return fmt.Sprintf("bs:sync-session:%016x:%s", routing.HashUserID(userID), syncID)
}

func pageField(page int) string { return "page:" + strconv.Itoa(page) }

func makePage(syncID string, page int, payload domain.PullPagePayload, pageCount int, targetVersion uint64) domain.PullPage {
	result := domain.PullPage{SyncID: syncID, Page: page, Mode: payload.Mode, Items: append([]domain.BookState(nil), payload.Items...)}
	if page == pageCount {
		version := targetVersion
		result.CacheVersion = &version
		return result
	}
	next := page + 1
	result.NextPage = &next
	return result
}

func parseNextPageResult(result any, syncID string, requestedPage int) (domain.PullPage, error) {
	values, ok := result.([]any)
	if !ok || len(values) == 0 {
		return domain.PullPage{}, domain.ErrSyncSessionCorrupted
	}
	status, ok := asString(values[0])
	if !ok {
		return domain.PullPage{}, domain.ErrSyncSessionCorrupted
	}
	switch status {
	case "EXPIRED":
		if len(values) == 1 {
			return domain.PullPage{}, domain.ErrSyncSessionExpired
		}
	case "FORBIDDEN":
		if len(values) == 1 {
			return domain.PullPage{}, domain.ErrSyncSessionForbidden
		}
	case "CORRUPTED":
		if len(values) == 1 {
			return domain.PullPage{}, domain.ErrSyncSessionCorrupted
		}
	case "OUT_OF_ORDER":
		if len(values) == 2 {
			if _, err := parsePositiveInt(values[1]); err == nil {
				return domain.PullPage{}, domain.ErrPageOutOfOrder
			}
		}
	case "PAGE":
		if len(values) == 5 {
			servedPage, err := parsePositiveInt(values[1])
			if err != nil || servedPage != requestedPage {
				return domain.PullPage{}, domain.ErrSyncSessionCorrupted
			}
			encoded, ok := asBytes(values[2])
			if !ok || len(encoded) == 0 {
				return domain.PullPage{}, domain.ErrSyncSessionCorrupted
			}
			isLast, ok := asString(values[3])
			if !ok || (isLast != "0" && isLast != "1") {
				return domain.PullPage{}, domain.ErrSyncSessionCorrupted
			}
			payload, err := DecodePage(encoded)
			if err != nil {
				return domain.PullPage{}, domain.ErrSyncSessionCorrupted
			}
			result := domain.PullPage{SyncID: syncID, Page: servedPage, Mode: payload.Mode, Items: append([]domain.BookState(nil), payload.Items...)}
			if isLast == "0" {
				next := servedPage + 1
				result.NextPage = &next
				return result, nil
			}
			version, err := parseUint64(values[4])
			if err != nil {
				return domain.PullPage{}, domain.ErrSyncSessionCorrupted
			}
			result.CacheVersion = &version
			return result, nil
		}
	}
	return domain.PullPage{}, domain.ErrSyncSessionCorrupted
}

func asString(value any) (string, bool) {
	switch value := value.(type) {
	case string:
		return value, true
	case []byte:
		return string(value), true
	default:
		return "", false
	}
}

func asBytes(value any) ([]byte, bool) {
	switch value := value.(type) {
	case string:
		return []byte(value), true
	case []byte:
		return value, true
	default:
		return nil, false
	}
}

func parsePositiveInt(value any) (int, error) {
	text, ok := asString(value)
	if !ok {
		return 0, fmt.Errorf("not a string")
	}
	parsed, err := strconv.Atoi(text)
	if err != nil || parsed < 1 {
		return 0, fmt.Errorf("not a positive page")
	}
	return parsed, nil
}

func parseUint64(value any) (uint64, error) {
	text, ok := asString(value)
	if !ok {
		return 0, fmt.Errorf("not a string")
	}
	return strconv.ParseUint(text, 10, 64)
}
