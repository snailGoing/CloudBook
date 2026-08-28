package redis_test

import (
	"context"
	"fmt"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/snailGoing/CloudBook/internal/domain"
	redisstore "github.com/snailGoing/CloudBook/internal/session/redis"
	"github.com/redis/go-redis/v9"
)

var (
	ctx      = context.Background()
	identity = domain.Identity{UserID: 42, DeviceID: "00000000-0000-4000-8000-000000000001"}
)

func TestCreateReturnsFirstPageAndStoresFixedSession(t *testing.T) {
	store, mini := newMiniRedisStore(t)
	first, err := store.Create(ctx, identity, projection(3, 13), 2)
	if err != nil {
		t.Fatalf("Create() error = %v", err)
	}
	if first.Page != 1 || first.NextPage == nil || *first.NextPage != 2 || first.CacheVersion != nil {
		t.Fatalf("first page = %#v, want page 1, next 2, no cache version", first)
	}
	if got := pageBookIDs(first); fmt.Sprint(got) != "[1 2]" {
		t.Fatalf("first page IDs = %v, want [1 2]", got)
	}
	key := onlySessionKey(t, mini)
	if !mini.Exists(key) {
		t.Fatal("Create() did not persist session hash")
	}
	if got := mini.TTL(key); got <= 0 || got > redisstore.SessionTTL {
		t.Fatalf("session TTL = %v, want within (0, %v]", got, redisstore.SessionTTL)
	}
	wantBytes := len(mini.HGet(key, "page:1")) + len(mini.HGet(key, "page:2"))
	if first.SessionBytes != wantBytes || first.SessionBytes <= 0 {
		t.Fatalf("first page SessionBytes = %d, want encoded page total %d", first.SessionBytes, wantBytes)
	}
}

func TestNextRejectsSkippedPageAndReplaysPreviousPage(t *testing.T) {
	store, _ := newMiniRedisStore(t)
	first := mustCreate(t, store, projection(5, 13), 2)

	if _, err := store.Next(ctx, identity, first.SyncID, 3); err != domain.ErrPageOutOfOrder {
		t.Fatalf("Next(page 3) error = %v, want %v", err, domain.ErrPageOutOfOrder)
	}
	page2 := mustNext(t, store, identity, first.SyncID, 2)
	replay := mustNext(t, store, identity, first.SyncID, 2)
	if !equalPage(replay, page2) {
		t.Fatalf("replayed page = %#v, want %#v", replay, page2)
	}
}

func TestNextRejectsSessionOwnershipMismatch(t *testing.T) {
	store, mini := newMiniRedisStore(t)
	first := mustCreate(t, store, projection(3, 13), 1)
	mini.HSet(onlySessionKey(t, mini), "user_id", "43")
	if _, err := store.Next(ctx, identity, first.SyncID, 2); err != domain.ErrSyncSessionForbidden {
		t.Fatalf("Next(mismatched stored user) error = %v, want %v", err, domain.ErrSyncSessionForbidden)
	}

	first = mustCreate(t, store, projection(3, 13), 1)
	otherDevice := domain.Identity{UserID: identity.UserID, DeviceID: "00000000-0000-4000-8000-000000000002"}
	if _, err := store.Next(ctx, otherDevice, first.SyncID, 2); err != domain.ErrSyncSessionForbidden {
		t.Fatalf("Next(other device) error = %v, want %v", err, domain.ErrSyncSessionForbidden)
	}
}

func TestNextDoesNotRenewSessionTTL(t *testing.T) {
	store, mini := newMiniRedisStore(t)
	first := mustCreate(t, store, projection(3, 13), 1)
	mini.FastForward(2 * time.Minute)
	key := onlySessionKey(t, mini)
	before := mini.TTL(key)
	_ = mustNext(t, store, identity, first.SyncID, 2)
	after := mini.TTL(key)
	if after > before {
		t.Fatalf("Next() renewed TTL: before %v, after %v", before, after)
	}
}

func TestNextReportsExpiredSession(t *testing.T) {
	store, mini := newMiniRedisStore(t)
	first := mustCreate(t, store, projection(3, 13), 1)
	mini.FastForward(redisstore.SessionTTL)
	if _, err := store.Next(ctx, identity, first.SyncID, 2); err != domain.ErrSyncSessionExpired {
		t.Fatalf("Next(expired) error = %v, want %v", err, domain.ErrSyncSessionExpired)
	}
}

func TestNextReportsCorruptedSession(t *testing.T) {
	store, mini := newMiniRedisStore(t)
	first := mustCreate(t, store, projection(3, 13), 1)
	mini.HDel(onlySessionKey(t, mini), "page:2")
	if _, err := store.Next(ctx, identity, first.SyncID, 2); err != domain.ErrSyncSessionCorrupted {
		t.Fatalf("Next(corrupted) error = %v, want %v", err, domain.ErrSyncSessionCorrupted)
	}
}

func TestNextReportsSessionWithMissingMetadataAsCorrupted(t *testing.T) {
	store, mini := newMiniRedisStore(t)
	first := mustCreate(t, store, projection(3, 13), 1)
	mini.HDel(onlySessionKey(t, mini), "mode")
	if _, err := store.Next(ctx, identity, first.SyncID, 2); err != domain.ErrSyncSessionCorrupted {
		t.Fatalf("Next(missing mode) error = %v, want %v", err, domain.ErrSyncSessionCorrupted)
	}
}

func TestNextReportsExistingSessionMissingUserIDAsCorrupted(t *testing.T) {
	store, mini := newMiniRedisStore(t)
	first := mustCreate(t, store, projection(3, 13), 1)
	mini.HDel(onlySessionKey(t, mini), "user_id")
	if _, err := store.Next(ctx, identity, first.SyncID, 2); err != domain.ErrSyncSessionCorrupted {
		t.Fatalf("Next(missing user_id) error = %v, want %v", err, domain.ErrSyncSessionCorrupted)
	}
}

func TestNextRejectsOutOfRangePageAsCorrupted(t *testing.T) {
	store, _ := newMiniRedisStore(t)
	first := mustCreate(t, store, projection(3, 13), 2)
	if _, err := store.Next(ctx, identity, first.SyncID, 3); err != domain.ErrSyncSessionCorrupted {
		t.Fatalf("Next(page beyond final) error = %v, want %v", err, domain.ErrSyncSessionCorrupted)
	}
}

func TestNextRejectsNoncanonicalNumericMetadataWithoutAdvancing(t *testing.T) {
	cases := []struct {
		name  string
		field string
		value string
	}{
		{name: "fractional page count", field: "page_count", value: "2.5"},
		{name: "leading zero page count", field: "page_count", value: "02"},
		{name: "fractional last served page", field: "last_served_page", value: "1.5"},
		{name: "leading zero last served page", field: "last_served_page", value: "01"},
		{name: "fractional target version", field: "target_version", value: "13.5"},
		{name: "leading zero target version", field: "target_version", value: "013"},
		{name: "overflow target version", field: "target_version", value: "18446744073709551616"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			store, mini := newMiniRedisStore(t)
			first := mustCreate(t, store, projection(3, 13), 2)
			key := onlySessionKey(t, mini)
			mini.HSet(key, tc.field, tc.value)
			before := mini.HGet(key, "last_served_page")

			if _, err := store.Next(ctx, identity, first.SyncID, 2); err != domain.ErrSyncSessionCorrupted {
				t.Fatalf("Next() error = %v, want %v after %s=%q", err, domain.ErrSyncSessionCorrupted, tc.field, tc.value)
			}
			if got := mini.HGet(key, "last_served_page"); got != before {
				t.Fatalf("last_served_page after rejected metadata = %q, want unchanged %q", got, before)
			}
		})
	}
}

func TestCreateRejectsOversizedCompressedResultWithoutWritingSession(t *testing.T) {
	store, mini := newMiniRedisStore(t)
	projection := domain.PullProjection{Mode: domain.SyncFull, TargetVersion: 13}
	for i := 0; i < 6; i++ {
		projection.States = append(projection.States, domain.BookState{BookID: uint64(i + 1), BookName: noisyText(redisstore.MaxSessionBytes)})
	}
	if _, err := store.Create(ctx, identity, projection, 1); err != domain.ErrSyncResultTooLarge {
		t.Fatalf("Create(oversized) error = %v, want %v", err, domain.ErrSyncResultTooLarge)
	}
	if got := mini.Keys(); len(got) != 0 {
		t.Fatalf("Create(oversized) wrote Redis keys %v", got)
	}
}

func TestNextReturnsCacheVersionOnlyOnLastPage(t *testing.T) {
	store, _ := newMiniRedisStore(t)
	first := mustCreate(t, store, projection(3, 13), 1)
	second := mustNext(t, store, identity, first.SyncID, 2)
	if second.CacheVersion != nil {
		t.Fatalf("page 2 cache version = %v, want nil", *second.CacheVersion)
	}
	last := mustNext(t, store, identity, first.SyncID, 3)
	if last.CacheVersion == nil || *last.CacheVersion != 13 || last.NextPage != nil {
		t.Fatalf("last page = %#v, want cache version 13 and no next page", last)
	}
}

func TestCreateRejectsPageSizeAboveLimit(t *testing.T) {
	store, _ := newMiniRedisStore(t)
	if _, err := store.Create(ctx, identity, projection(1, 13), redisstore.MaxPageItems+1); err == nil {
		t.Fatal("Create(page size above max) error = nil, want error")
	}
}

func newMiniRedisStore(t *testing.T) (*redisstore.Store, *miniredis.Miniredis) {
	t.Helper()
	mini := miniredis.RunT(t)
	client := redis.NewClient(&redis.Options{Addr: mini.Addr()})
	t.Cleanup(func() { _ = client.Close() })
	return redisstore.New(client), mini
}

func projection(items int, version uint64) domain.PullProjection {
	states := make([]domain.BookState, items)
	for i := range states {
		states[i] = domain.BookState{BookID: uint64(i + 1), BookName: fmt.Sprintf("Book %d", i+1), OnShelf: true}
	}
	return domain.PullProjection{Mode: domain.SyncFull, TargetVersion: version, States: states}
}

func mustCreate(t *testing.T, store *redisstore.Store, p domain.PullProjection, pageSize int) domain.PullPage {
	t.Helper()
	page, err := store.Create(ctx, identity, p, pageSize)
	if err != nil {
		t.Fatalf("Create() error = %v", err)
	}
	return page
}

func mustNext(t *testing.T, store *redisstore.Store, who domain.Identity, syncID string, page int) domain.PullPage {
	t.Helper()
	got, err := store.Next(ctx, who, syncID, page)
	if err != nil {
		t.Fatalf("Next(page %d) error = %v", page, err)
	}
	return got
}

func onlySessionKey(t *testing.T, mini *miniredis.Miniredis) string {
	t.Helper()
	keys := mini.Keys()
	if len(keys) != 1 {
		t.Fatalf("Redis keys = %v, want one session key", keys)
	}
	return keys[0]
}

func noisyText(size int) string {
	var builder strings.Builder
	builder.Grow(size)
	state := uint64(1)
	for i := 0; i < size; i++ {
		state = state*6364136223846793005 + 1442695040888963407
		builder.WriteByte(byte(33 + state%90))
	}
	return builder.String()
}

func pageBookIDs(page domain.PullPage) []uint64 {
	ids := make([]uint64, len(page.Items))
	for i, state := range page.Items {
		ids[i] = state.BookID
	}
	return ids
}

func equalPayload(got, want domain.PullPagePayload) bool {
	return fmt.Sprintf("%#v", got) == fmt.Sprintf("%#v", want)
}

func equalPage(got, want domain.PullPage) bool {
	return reflect.DeepEqual(got, want)
}
