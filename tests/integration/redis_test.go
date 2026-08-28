//go:build integration

package integration_test

import (
	"context"
	"fmt"
	"net/http"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/snailGoing/CloudBook/internal/domain"
	"github.com/snailGoing/CloudBook/internal/routing"
	redisstore "github.com/snailGoing/CloudBook/internal/session/redis"
	redisclient "github.com/redis/go-redis/v9"
)

func TestRealRedisPaginationIsImmutableOwnedOrderedAndFixedTTL(t *testing.T) {
	client := newAPIClient(t)
	status, seeded := client.upload(0, addOperation(5001), addOperation(5002), addOperation(5003))
	assertStatus(t, status, http.StatusOK, seeded)

	status, first := client.pull(nil, 1)
	assertStatus(t, status, http.StatusOK, first)
	assertNoEarlyVersion(t, first)
	if first.SyncID == "" || first.NextPage == nil || *first.NextPage != 2 || len(first.Items) != 1 {
		t.Fatalf("first page = %#v, want one item and page 2", first)
	}

	redis := openTestRedis(t)
	keys, err := redis.Keys(context.Background(), "bs:sync-session:*:"+first.SyncID).Result()
	if err != nil || len(keys) != 1 {
		t.Fatalf("session keys = %v, error=%v, want exactly one", keys, err)
	}
	key := keys[0]
	ttlBefore, err := redis.PTTL(context.Background(), key).Result()
	if err != nil {
		t.Fatalf("read initial session TTL: %v", err)
	}
	if ttlBefore <= 0 || ttlBefore > redisstore.SessionTTL {
		t.Fatalf("initial session TTL = %s, want positive and at most %s", ttlBefore, redisstore.SessionTTL)
	}

	status, mutated := client.upload(1, removeOperation(5002))
	assertStatus(t, status, http.StatusOK, mutated)
	assertApplied(t, mutated, 2)

	status, second := client.next(first.SyncID, 2)
	assertStatus(t, status, http.StatusOK, second)
	assertNoEarlyVersion(t, second)
	if len(second.Items) != 1 || second.Items[0].BookID != "5002" || !second.Items[0].OnShelf || second.Items[0].LastOpType != string(domain.Add) || second.Items[0].LastChangeVersion != "1" {
		t.Fatalf("old session page 2 = %#v, want original version-1 ADD state", second.Items)
	}
	status, replay := client.next(first.SyncID, 2)
	assertStatus(t, status, http.StatusOK, replay)
	if !reflect.DeepEqual(pagePayload(second), pagePayload(replay)) {
		t.Fatalf("page 2 replay changed: first=%#v replay=%#v", second, replay)
	}
	ttlAfter, err := redis.PTTL(context.Background(), key).Result()
	if err != nil {
		t.Fatalf("read replay session TTL: %v", err)
	}
	if ttlAfter > ttlBefore+100*time.Millisecond {
		t.Fatalf("session TTL increased from %s to %s; reads must not renew it", ttlBefore, ttlAfter)
	}

	otherDevice := *client
	otherDevice.device = "00000000-0000-4000-8000-000000000002"
	status, forbidden := otherDevice.next(first.SyncID, 3)
	assertStatus(t, status, http.StatusForbidden, forbidden)
	if forbidden.Code != "SYNC_SESSION_FORBIDDEN" {
		t.Fatalf("other-device code = %q, want SYNC_SESSION_FORBIDDEN", forbidden.Code)
	}

	status, last := client.next(first.SyncID, 3)
	assertStatus(t, status, http.StatusOK, last)
	assertVersion(t, last, 1)
	if last.NextPage != nil || len(last.Items) != 1 {
		t.Fatalf("last page = %#v, want final one-item page", last)
	}
	if last.Items[0].BookID != "5003" || last.Items[0].LastChangeVersion != "1" {
		t.Fatalf("old session final item = %#v, want original version-1 state", last.Items[0])
	}
	status, beyond := client.next(first.SyncID, 4)
	assertStatus(t, status, http.StatusInternalServerError, beyond)
	if beyond.Code != "SYNC_SESSION_CORRUPTED" {
		t.Fatalf("page beyond final code = %q, want SYNC_SESSION_CORRUPTED", beyond.Code)
	}

	versionOne := uint64(1)
	status, fresh := client.pull(&versionOne, 200)
	assertStatus(t, status, http.StatusOK, fresh)
	assertBook(t, fresh, 5002, false, domain.Remove, 2)
}

func pagePayload(response apiResponse) apiResponse {
	response.RequestID = ""
	response.ServerTimeMS = 0
	return response
}

func TestRealRedisRejectsJumpCorruptionExpirationAndOversizedSessionAtomically(t *testing.T) {
	client := newAPIClient(t)
	status, response := client.upload(0, addOperation(5101), addOperation(5102), addOperation(5103))
	assertStatus(t, status, http.StatusOK, response)

	status, jumpFirst := client.pull(nil, 1)
	assertStatus(t, status, http.StatusOK, jumpFirst)
	status, jumped := client.next(jumpFirst.SyncID, 3)
	assertStatus(t, status, http.StatusConflict, jumped)
	if jumped.Code != "PAGE_OUT_OF_ORDER" {
		t.Fatalf("jump code = %q, want PAGE_OUT_OF_ORDER", jumped.Code)
	}

	redis := openTestRedis(t)
	status, corruptFirst := client.pull(nil, 1)
	assertStatus(t, status, http.StatusOK, corruptFirst)
	corruptKey := onlyRedisSessionKey(t, redis, corruptFirst.SyncID)
	if err := redis.HDel(context.Background(), corruptKey, "page:2").Err(); err != nil {
		t.Fatalf("delete page payload: %v", err)
	}
	status, corrupted := client.next(corruptFirst.SyncID, 2)
	assertStatus(t, status, http.StatusInternalServerError, corrupted)
	if corrupted.Code != "SYNC_SESSION_CORRUPTED" {
		t.Fatalf("corrupt session code = %q, want SYNC_SESSION_CORRUPTED", corrupted.Code)
	}

	status, expireFirst := client.pull(nil, 1)
	assertStatus(t, status, http.StatusOK, expireFirst)
	expireKey := onlyRedisSessionKey(t, redis, expireFirst.SyncID)
	if err := redis.PExpire(context.Background(), expireKey, time.Millisecond).Err(); err != nil {
		t.Fatalf("expire session: %v", err)
	}
	time.Sleep(5 * time.Millisecond)
	status, expired := client.next(expireFirst.SyncID, 2)
	assertStatus(t, status, http.StatusGone, expired)
	if expired.Code != "SYNC_SESSION_EXPIRED" {
		t.Fatalf("expired session code = %q, want SYNC_SESSION_EXPIRED", expired.Code)
	}

	identity := domain.Identity{UserID: uniqueUserID(), DeviceID: testDeviceID}
	store := redisstore.New(redis)
	projection := domain.PullProjection{Mode: domain.SyncFull, TargetVersion: 99, States: schemaSizedNoisyStates(5200)}
	ownedPrefix := fmt.Sprintf("bs:sync-session:%016x:*", routing.HashUserID(identity.UserID))
	t.Cleanup(func() {
		keys, err := redis.Keys(context.Background(), ownedPrefix).Result()
		if err != nil {
			t.Errorf("list owned Redis sessions during cleanup: %v", err)
			return
		}
		if len(keys) > 0 {
			if err := redis.Del(context.Background(), keys...).Err(); err != nil {
				t.Errorf("delete owned Redis sessions during cleanup: %v", err)
			}
		}
	})
	before, err := redis.Keys(context.Background(), ownedPrefix).Result()
	if err != nil {
		t.Fatalf("list owned Redis sessions before oversized create: %v", err)
	}
	if len(before) != 0 {
		t.Fatalf("owned Redis sessions before oversized create = %v, want none", before)
	}
	_, err = store.Create(context.Background(), identity, projection, redisstore.MaxPageItems)
	if err != domain.ErrSyncResultTooLarge {
		t.Fatalf("Create(oversized) error = %v, want %v", err, domain.ErrSyncResultTooLarge)
	}
	after, err := redis.Keys(context.Background(), ownedPrefix).Result()
	if err != nil {
		t.Fatalf("list owned Redis sessions after oversized create: %v", err)
	}
	if len(after) != 0 {
		t.Fatalf("oversized Create left owned Redis sessions = %v, want none", after)
	}
}

func openTestRedis(t testing.TB) *redisclient.Client {
	t.Helper()
	client := redisclient.NewClient(&redisclient.Options{Addr: integrationEnvironment().redisAddr})
	t.Cleanup(func() { _ = client.Close() })
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := client.Ping(ctx).Err(); err != nil {
		t.Fatalf("ping Redis: %v", err)
	}
	return client
}

func onlyRedisSessionKey(t *testing.T, redis *redisclient.Client, syncID string) string {
	t.Helper()
	keys, err := redis.Keys(context.Background(), "bs:sync-session:*:"+syncID).Result()
	if err != nil || len(keys) != 1 {
		t.Fatalf("Redis keys for sync %s = %v, error=%v, want one", syncID, keys, err)
	}
	return keys[0]
}

func assertNoEarlyVersion(t *testing.T, response apiResponse) {
	t.Helper()
	if response.CacheVersion != nil {
		t.Fatalf("non-final page exposed cache_ver %q", *response.CacheVersion)
	}
}

func schemaSizedNoisyStates(count int) []domain.BookState {
	states := make([]domain.BookState, count)
	for index := range states {
		states[index] = domain.BookState{
			BookID:   uint64(index + 1),
			BookName: noisyASCII(255, uint64(index)*4+1),
			Author:   noisyASCII(255, uint64(index)*4+2),
			CoverURI: noisyASCII(512, uint64(index)*4+3),
			AnchorID: noisyASCII(64, uint64(index)*4+4),
			OnShelf:  true,
		}
	}
	return states
}

func noisyASCII(size int, seed uint64) string {
	var builder strings.Builder
	builder.Grow(size)
	state := seed + 1
	for index := 0; index < size; index++ {
		state = state*6364136223846793005 + 1442695040888963407
		builder.WriteByte(byte(33 + state%90))
	}
	return builder.String()
}
