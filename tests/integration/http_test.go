//go:build integration

package integration_test

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	_ "github.com/go-sql-driver/mysql"
	"github.com/snailGoing/CloudBook/internal/domain"
	"github.com/snailGoing/CloudBook/internal/routing"
)

const testDeviceID = "00000000-0000-4000-8000-000000000001"

var uniqueSequence atomic.Uint64

type testEnvironment struct {
	baseURL      string
	mysqlDSN     [2]string
	redisAddr    string
	kafkaBrokers []string
}

type apiClient struct {
	t       testing.TB
	baseURL string
	userID  uint64
	device  string
	http    *http.Client
}

type apiResponse struct {
	RequestID    string       `json:"request_id"`
	ServerTimeMS int64        `json:"server_time_ms"`
	Code         string       `json:"code"`
	Page         int          `json:"page"`
	Mode         string       `json:"mode"`
	SyncID       string       `json:"sync_id"`
	Items        []apiBook    `json:"items"`
	NextPage     *int         `json:"next_page"`
	CacheVersion *string      `json:"cache_ver"`
	ItemResults  []itemResult `json:"item_results"`
}

type apiBook struct {
	BookID            string `json:"book_id"`
	BookName          string `json:"book_name"`
	Author            string `json:"author"`
	OnShelf           bool   `json:"on_shelf"`
	LastOpType        string `json:"last_op_type"`
	LastChangeVersion string `json:"last_change_ver"`
}

type itemResult struct {
	OpID   string `json:"op_id"`
	Status string `json:"status"`
}

type uploadItem struct {
	OpID        string `json:"op_id"`
	BookID      string `json:"book_id"`
	Type        string `json:"type"`
	ChangedAtMS int64  `json:"changed_at_ms"`
	BookName    string `json:"book_name"`
	Author      string `json:"author"`
}

type uploadBody struct {
	DeviceID    string       `json:"device_id"`
	ClientNowMS int64        `json:"client_now_ms"`
	Items       []uploadItem `json:"items"`
}

func TestFullEmptyDeltaAndTombstoneLifecycle(t *testing.T) {
	client := newAPIClient(t)

	status, initial := client.pull(nil, 200)
	assertStatus(t, status, http.StatusOK, initial)
	assertVersion(t, initial, 0)
	if initial.Mode != string(domain.SyncFull) || len(initial.Items) != 0 {
		t.Fatalf("initial pull = %#v, want empty FULL", initial)
	}

	status, added := client.upload(0, addOperation(1001))
	assertStatus(t, status, http.StatusOK, added)
	assertApplied(t, added, 1)

	status, full := client.pull(nil, 200)
	assertStatus(t, status, http.StatusOK, full)
	assertBook(t, full, 1001, true, domain.Add, 1)

	versionOne := uint64(1)
	status, emptyDelta := client.pull(&versionOne, 200)
	assertStatus(t, status, http.StatusOK, emptyDelta)
	assertVersion(t, emptyDelta, 1)
	if emptyDelta.Mode != string(domain.SyncDelta) || len(emptyDelta.Items) != 0 {
		t.Fatalf("unchanged pull = %#v, want empty DELTA", emptyDelta)
	}

	status, removed := client.upload(1, removeOperation(1001))
	assertStatus(t, status, http.StatusOK, removed)
	assertApplied(t, removed, 2)

	status, delta := client.pull(&versionOne, 200)
	assertStatus(t, status, http.StatusOK, delta)
	assertBook(t, delta, 1001, false, domain.Remove, 2)
}

func TestConcurrentUploadsYieldBusyOrStaleWithoutPartialWrites(t *testing.T) {
	client := newAPIClient(t)
	status, initial := client.pull(nil, 200)
	assertStatus(t, status, http.StatusOK, initial)

	const contenders = 8
	start := make(chan struct{})
	type result struct {
		status int
		body   apiResponse
	}
	results := make(chan result, contenders)
	var workers sync.WaitGroup
	for index := 0; index < contenders; index++ {
		workers.Add(1)
		go func(index int) {
			defer workers.Done()
			<-start
			status, body := client.upload(0, addOperation(uint64(2000+index)))
			results <- result{status: status, body: body}
		}(index)
	}
	close(start)
	workers.Wait()
	close(results)

	applied := 0
	for result := range results {
		switch {
		case result.status == http.StatusOK:
			applied++
			assertApplied(t, result.body, 1)
		case result.status == http.StatusConflict && (result.body.Code == "SYNC_BUSY" || result.body.Code == "CACHE_VER_STALE"):
		default:
			t.Fatalf("concurrent upload status/body = %d/%#v, want applied, busy, or stale", result.status, result.body)
		}
	}
	if applied != 1 {
		t.Fatalf("applied uploads = %d, want exactly 1", applied)
	}

	route := testRoute(t, client.userID)
	var version, stateCount, outboxCount uint64
	queryRow(t, route.Writer, "SELECT current_cache_ver FROM user_sync_clock WHERE slot_id=? AND user_id=?", route.SlotID, client.userID).Scan(&version)
	queryRow(t, route.Writer, "SELECT COUNT(*) FROM `"+route.StateTable+"` WHERE slot_id=? AND user_id=?", route.SlotID, client.userID).Scan(&stateCount)
	queryRow(t, route.Writer, "SELECT COUNT(*) FROM `"+route.OutboxTable+"` WHERE slot_id=? AND user_id=?", route.SlotID, client.userID).Scan(&outboxCount)
	if version != 1 || stateCount != 1 || outboxCount != 1 {
		t.Fatalf("durable concurrent result version/state/outbox = %d/%d/%d, want 1/1/1", version, stateCount, outboxCount)
	}
}

func BenchmarkPublicPullSinglePage(b *testing.B) {
	client := newAPIClient(b)
	status, response := client.pull(nil, 200)
	assertStatus(b, status, http.StatusOK, response)

	b.ResetTimer()
	for index := 0; index < b.N; index++ {
		status, response := client.pull(nil, 200)
		if status != http.StatusOK {
			b.Fatalf("pull status/body = %d/%#v", status, response)
		}
	}
}

func integrationEnvironment() testEnvironment {
	return testEnvironment{
		baseURL: envOr("BOOKSHELF_BASE_URL", "http://127.0.0.1:8080"),
		mysqlDSN: [2]string{
			envOr("MYSQL_CLUSTER_0_TEST_DSN", "bookshelf:bookshelf-local-app@tcp(127.0.0.1:33060)/bookshelf?parseTime=true&loc=UTC"),
			envOr("MYSQL_CLUSTER_1_TEST_DSN", "bookshelf:bookshelf-local-app@tcp(127.0.0.1:33061)/bookshelf?parseTime=true&loc=UTC"),
		},
		redisAddr:    envOr("REDIS_TEST_ADDR", "127.0.0.1:6379"),
		kafkaBrokers: strings.Split(envOr("KAFKA_TEST_BROKERS", "127.0.0.1:29092"), ","),
	}
}

func envOr(name, fallback string) string {
	if value := strings.TrimSpace(os.Getenv(name)); value != "" {
		return value
	}
	return fallback
}

func newAPIClient(t testing.TB) *apiClient {
	t.Helper()
	client := &apiClient{
		t:       t,
		baseURL: integrationEnvironment().baseURL,
		userID:  uniqueUserID(),
		device:  testDeviceID,
		http:    &http.Client{Timeout: 10 * time.Second},
	}
	cleanupUser(t, client.userID)
	return client
}

func uniqueUserID() uint64 {
	return uint64(time.Now().UnixNano()) ^ (uniqueSequence.Add(1) << 32)
}

func uniqueUUID() string {
	value := uint64(time.Now().UnixNano()) ^ uniqueSequence.Add(1)
	return fmt.Sprintf("%08x-0000-4000-8000-%012x", uint32(value>>32), value&0xffffffffffff)
}

func addOperation(bookID uint64) uploadItem {
	now := time.Now().UnixMilli()
	return uploadItem{OpID: uniqueUUID(), BookID: strconv.FormatUint(bookID, 10), Type: string(domain.Add), ChangedAtMS: now, BookName: fmt.Sprintf("Book %d", bookID), Author: "Integration Author"}
}

func removeOperation(bookID uint64) uploadItem {
	return uploadItem{OpID: uniqueUUID(), BookID: strconv.FormatUint(bookID, 10), Type: string(domain.Remove), ChangedAtMS: time.Now().UnixMilli()}
}

func (client *apiClient) pull(version *uint64, limit int) (int, apiResponse) {
	client.t.Helper()
	path := fmt.Sprintf("/api/v1/shelf/list?page=1&limit=%d", limit)
	if version != nil {
		path += "&cache_ver=" + strconv.FormatUint(*version, 10)
	}
	return client.request(http.MethodGet, path, nil)
}

func (client *apiClient) next(syncID string, page int) (int, apiResponse) {
	client.t.Helper()
	return client.request(http.MethodGet, fmt.Sprintf("/api/v1/shelf/list?sync_id=%s&page=%d", syncID, page), nil)
}

func (client *apiClient) upload(version uint64, items ...uploadItem) (int, apiResponse) {
	client.t.Helper()
	now := time.Now().UnixMilli()
	for index := range items {
		if items[index].ChangedAtMS == 0 {
			items[index].ChangedAtMS = now
		}
	}
	body := uploadBody{DeviceID: client.device, ClientNowMS: now, Items: items}
	return client.request(http.MethodPost, "/api/v1/shelf/update?cache_ver="+strconv.FormatUint(version, 10), body)
}

func (client *apiClient) request(method, path string, body any) (int, apiResponse) {
	client.t.Helper()
	var input io.Reader
	if body != nil {
		encoded, err := json.Marshal(body)
		if err != nil {
			client.t.Fatalf("marshal request: %v", err)
		}
		input = bytes.NewReader(encoded)
	}
	request, err := http.NewRequestWithContext(context.Background(), method, client.baseURL+path, input)
	if err != nil {
		client.t.Fatalf("new request: %v", err)
	}
	request.Header.Set("X-User-ID", strconv.FormatUint(client.userID, 10))
	request.Header.Set("X-Device-ID", client.device)
	request.Header.Set("Content-Type", "application/json")
	response, err := client.http.Do(request)
	if err != nil {
		client.t.Fatalf("%s %s: %v", method, path, err)
	}
	defer response.Body.Close()
	var decoded apiResponse
	if err := json.NewDecoder(response.Body).Decode(&decoded); err != nil {
		client.t.Fatalf("decode %s %s response: %v", method, path, err)
	}
	return response.StatusCode, decoded
}

func assertStatus(t testing.TB, got, want int, body apiResponse) {
	t.Helper()
	if got != want {
		t.Fatalf("HTTP status = %d, want %d; body=%#v", got, want, body)
	}
	if body.RequestID == "" || body.ServerTimeMS <= 0 {
		t.Fatalf("response metadata = %#v, want request ID and server time", body)
	}
}

func assertVersion(t testing.TB, response apiResponse, want uint64) {
	t.Helper()
	if response.CacheVersion == nil || *response.CacheVersion != strconv.FormatUint(want, 10) {
		t.Fatalf("cache_ver = %v, want %d", response.CacheVersion, want)
	}
}

func assertApplied(t testing.TB, response apiResponse, wantVersion uint64) {
	t.Helper()
	assertVersion(t, response, wantVersion)
	if len(response.ItemResults) == 0 || response.ItemResults[0].Status != string(domain.AppliedClientWins) {
		t.Fatalf("item results = %#v, want APPLIED_CLIENT_WINS", response.ItemResults)
	}
}

func assertBook(t testing.TB, response apiResponse, bookID uint64, onShelf bool, operation domain.OperationType, version uint64) {
	t.Helper()
	assertVersion(t, response, version)
	for _, book := range response.Items {
		if book.BookID == strconv.FormatUint(bookID, 10) {
			if book.OnShelf != onShelf || book.LastOpType != string(operation) || book.LastChangeVersion != strconv.FormatUint(version, 10) {
				t.Fatalf("book %d = %#v, want shelf=%v op=%s version=%d", bookID, book, onShelf, operation, version)
			}
			return
		}
	}
	t.Fatalf("book %d missing from response %#v", bookID, response)
}

func openTestDB(t testing.TB, cluster int) *sql.DB {
	t.Helper()
	db, err := sql.Open("mysql", integrationEnvironment().mysqlDSN[cluster])
	if err != nil {
		t.Fatalf("open MySQL cluster %d: %v", cluster, err)
	}
	t.Cleanup(func() { _ = db.Close() })
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := db.PingContext(ctx); err != nil {
		t.Fatalf("ping MySQL cluster %d: %v", cluster, err)
	}
	return db
}

func testRouter(t testing.TB) *routing.Router {
	t.Helper()
	clusters := map[string]*sql.DB{"0": openTestDB(t, 0), "1": openTestDB(t, 1)}
	var slots [256]string
	for index := range slots {
		slots[index] = strconv.Itoa(index & 1)
	}
	router, err := routing.New(slots, clusters)
	if err != nil {
		t.Fatalf("create test router: %v", err)
	}
	return router
}

func testRoute(t testing.TB, userID uint64) routing.Route {
	t.Helper()
	return testRouter(t).Route(userID)
}

func cleanupUser(t testing.TB, userID uint64) {
	t.Helper()
	route := testRoute(t, userID)
	cleanup := func() error {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		return cleanupUserRows(ctx, route, userID, 100, 100*time.Millisecond)
	}
	if err := cleanup(); err != nil {
		t.Fatalf("initial cleanup for user %d: %v", userID, err)
	}
	t.Cleanup(func() {
		if err := cleanup(); err != nil {
			t.Errorf("cleanup for user %d: %v", userID, err)
		}
	})
}

func cleanupUserRows(ctx context.Context, route routing.Route, userID uint64, attempts int, retryDelay time.Duration) error {
	for attempt := 1; attempt <= attempts; attempt++ {
		tx, err := route.Writer.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
		if err != nil {
			return fmt.Errorf("begin cleanup transaction: %w", err)
		}
		processing, err := lockCleanupOutboxRows(ctx, tx, route, userID)
		if err != nil {
			_ = tx.Rollback()
			return err
		}
		if processing {
			if err := tx.Rollback(); err != nil {
				return fmt.Errorf("rollback cleanup retry: %w", err)
			}
			if attempt == attempts {
				return fmt.Errorf("Outbox rows still PROCESSING after %d attempts", attempts)
			}
			timer := time.NewTimer(retryDelay)
			select {
			case <-ctx.Done():
				if !timer.Stop() {
					<-timer.C
				}
				return fmt.Errorf("wait to retry cleanup: %w", ctx.Err())
			case <-timer.C:
			}
			continue
		}

		queries := []struct {
			name  string
			query string
		}{
			{name: "Outbox", query: "DELETE FROM `" + route.OutboxTable + "` WHERE slot_id=? AND user_id=?"},
			{name: "state", query: "DELETE FROM `" + route.StateTable + "` WHERE slot_id=? AND user_id=?"},
			{name: "clock", query: "DELETE FROM user_sync_clock WHERE slot_id=? AND user_id=?"},
		}
		for _, deletion := range queries {
			if _, err := tx.ExecContext(ctx, deletion.query, route.SlotID, userID); err != nil {
				_ = tx.Rollback()
				return fmt.Errorf("delete cleanup %s rows: %w", deletion.name, err)
			}
		}
		if err := tx.Commit(); err != nil {
			return fmt.Errorf("commit cleanup transaction: %w", err)
		}
		return nil
	}
	return fmt.Errorf("cleanup exhausted without an attempt")
}

func lockCleanupOutboxRows(ctx context.Context, tx *sql.Tx, route routing.Route, userID uint64) (bool, error) {
	rows, err := tx.QueryContext(ctx, "SELECT status FROM `"+route.OutboxTable+"` WHERE slot_id=? AND user_id=? FOR UPDATE", route.SlotID, userID)
	if err != nil {
		return false, fmt.Errorf("lock cleanup Outbox rows: %w", err)
	}
	processing := false
	for rows.Next() {
		var status uint8
		if err := rows.Scan(&status); err != nil {
			_ = rows.Close()
			return false, fmt.Errorf("scan cleanup Outbox status: %w", err)
		}
		if status == 1 {
			processing = true
		}
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		return false, fmt.Errorf("iterate cleanup Outbox rows: %w", err)
	}
	if err := rows.Close(); err != nil {
		return false, fmt.Errorf("close cleanup Outbox rows: %w", err)
	}
	return processing, nil
}

func queryRow(t testing.TB, db *sql.DB, query string, args ...any) *sql.Row {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	t.Cleanup(cancel)
	return db.QueryRowContext(ctx, query, args...)
}
