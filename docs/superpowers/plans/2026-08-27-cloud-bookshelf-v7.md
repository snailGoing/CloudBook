# Cloud Bookshelf v7 Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Build and verify the complete Go cloud-bookshelf server defined by the approved v7 design.

**Architecture:** A single Go module produces an HTTP API process, an Outbox Relay process, and a migration utility. Domain rules are infrastructure-free; MySQL owns durable state and transactions, Redis owns only immutable multi-page sessions, and Kafka receives at-least-once Outbox events.

**Tech Stack:** Go 1.23, `net/http`, `log/slog`, MySQL 8 (`go-sql-driver/mysql`), Redis (`go-redis/v9`), Kafka (`franz-go`), xxHash64, UUIDv7, Zstandard, Prometheus, Docker Compose, k6.

**Spec:** `docs/superpowers/specs/2026-08-27-cloud-bookshelf-v7-design.md`

## Global Constraints

- Go version is 1.23; production code must pass `go test -race ./...`.
- MySQL is the only user-state and version source of truth.
- Redis may store only five-minute immutable multi-page `pull` sessions, capped at 4 MiB compressed.
- Every `pull` page and `upload` batch contains at most 200 entries.
- Every state query includes `slot_id + user_id`; dynamic table names come only from generated allowlists.
- A changed upload commits state, one account version increment, and one Outbox event in one cluster-local transaction.
- Kafka publishing never occurs while a MySQL transaction or row lock is held.
- JSON encodes every 64-bit identifier as a decimal string.
- Production mode never trusts raw development identity headers.
- No Redis account versions, user locks, upload idempotency records, or refresh-rate state.

---

## File Map

```text
go.mod, go.sum                         module and pinned dependencies
.gitignore                             local build and environment exclusions
Makefile                               build, test, compose, migration, smoke commands
cmd/bookshelf-api/main.go              API process lifecycle
cmd/outbox-relay/main.go               Relay process lifecycle
cmd/bookshelf-migrate/main.go          two-cluster schema migration utility
internal/config/config.go              environment parsing and validation
internal/domain/model.go               states, operations, results, API-neutral errors
internal/domain/normalize.go            upload validation and clock correction
internal/domain/merge.go                deterministic per-book merge rules
internal/routing/router.go              xxHash64, slot map, cluster and table allowlists
internal/storage/mysql/cluster.go       connection registry and health
internal/storage/mysql/schema.go        repeatable schema definitions and migration runner
internal/storage/mysql/pull.go          consistent-snapshot pull projection
internal/storage/mysql/upload.go        locked upload transaction and batch upsert
internal/storage/mysql/outbox.go        event insert, claim, sent/retry/dead transitions
internal/session/redis/store.go          session creation and next-page execution
internal/session/redis/codec.go          JSON plus Zstandard page codec
internal/session/redis/pull_next_page.lua embedded atomic page script
internal/sync/service.go                 pull and upload use-case orchestration
internal/messaging/kafka/publisher.go    two-topic Kafka publisher
internal/relay/relay.go                  bounded poll/publish/retry workers
internal/transport/httpapi/handler.go    routes and DTO conversion
internal/transport/httpapi/identity.go   trusted identity extraction
internal/transport/httpapi/errors.go     stable JSON error mapping
internal/observability/metrics.go        Prometheus instruments
deploy/compose.yaml                      MySQL x2, Redis, Kafka, API, Relay
deploy/Dockerfile                        reproducible Go image
scripts/smoke.sh                         real API and Kafka smoke flow
scripts/load.js                          k6 workload
tests/integration                        MySQL, Redis, HTTP, Relay integration suites
README.md                                setup, API examples, verification, operations
```

### Task 1: Module Foundation, Configuration, and Deterministic Routing

**Files:**
- Create: `go.mod`
- Create: `.gitignore`
- Create: `internal/config/config.go`
- Create: `internal/config/config_test.go`
- Create: `internal/routing/router.go`
- Create: `internal/routing/router_test.go`

**Interfaces:**
- Produces: `config.Load() (config.Config, error)` and `routing.New(slotMap [256]string, clusters map[string]*sql.DB) (*routing.Router, error)`.
- Produces: `(*routing.Router).Route(userID uint64) routing.Route` where `Route` has `ClusterID string`, `Writer *sql.DB`, `SlotID uint16`, `StateTable string`, and `OutboxTable string`.

- [ ] **Step 1: Write failing routing and config tests**

```go
func TestHash64Vectors(t *testing.T) {
	tests := []struct{ id, want uint64 }{
		{0, 0x34c96acdcadb1bbb},
		{1, 0x9f1ffc793b8a47da},
		{42, 0xa2c396223f8bdbdf},
		{1001, 0xb300ca8ff6be9860},
	}
	for _, tt := range tests {
		assert.Equal(t, tt.want, routing.HashUserID(tt.id))
	}
}

func TestRouterUsesOnlyAllowedNames(t *testing.T) {
	r := mustTestRouter(t)
	for id := uint64(0); id < 10000; id++ {
		route := r.Route(id)
		assert.Regexp(t, `^user_book_state_[0-9]{3}$`, route.StateTable)
		assert.Regexp(t, `^outbox_event_[0-9]{2}$`, route.OutboxTable)
	}
}
```

- [ ] **Step 2: Run the tests and verify RED**

Run: `go test ./internal/config ./internal/routing`

Expected: FAIL because the module and packages do not exist.

- [ ] **Step 3: Implement the minimal module, validated config, and router**

```go
func HashUserID(userID uint64) uint64 {
	var input [8]byte
	binary.BigEndian.PutUint64(input[:], userID)
	return xxhash.Sum64(input[:])
}

func (r *Router) Route(userID uint64) Route {
	h := HashUserID(userID)
	slot := uint16(h & 255)
	return Route{
		ClusterID: r.slotMap[slot],
		Writer: r.clusters[r.slotMap[slot]],
		SlotID: slot,
		StateTable: r.stateTables[(h>>8)&127],
		OutboxTable: r.outboxTables[(h>>15)&3],
	}
}
```

`config.Load` must require both MySQL DSNs outside test mode, validate all 256 slot assignments, parse durations and pool sizes, and reject `DEV_TRUSTED_HEADERS=true` when `ENV=production`.

- [ ] **Step 4: Run tests and verify GREEN**

Run: `go test ./internal/config ./internal/routing`

Expected: PASS with the four fixed xxHash64 vectors and invalid-config cases.

- [ ] **Step 5: Commit**

```bash
git add go.mod go.sum .gitignore internal/config internal/routing
git commit -m "feat: add project configuration and shard routing"
```

### Task 2: Domain Models, Validation, and Merge Rules

**Files:**
- Create: `internal/domain/model.go`
- Create: `internal/domain/normalize.go`
- Create: `internal/domain/normalize_test.go`
- Create: `internal/domain/merge.go`
- Create: `internal/domain/merge_test.go`

**Interfaces:**
- Produces: `domain.NormalizeUpload(req UploadRequest, receivedAt time.Time) (NormalizedUpload, error)`; the error is reserved for invalid top-level fields and duplicate operation IDs.
- Produces: `domain.MergeBatch(current map[uint64]BookState, upload NormalizedUpload) MergeOutcome`.
- `MergeOutcome` contains `Results []ItemResult` and `Changed []BookState`; caller assigns one shared `LastChangeVersion`.

- [ ] **Step 1: Write failing table-driven validation and merge tests**

```go
func TestNormalizeCorrectsClockAndKeepsOldOfflineOperation(t *testing.T) {
	req := validUpdateRequest()
	req.ClientNowMS = 2_000
	req.Items[0].ChangedAtMS = 1_500
	got, err := domain.NormalizeUpload(req, time.UnixMilli(12_000))
	require.NoError(t, err)
	require.Empty(t, got.Results)
	assert.Equal(t, int64(11_500), got.Items[0].EffectiveChangedAtMS)
}

func TestMergeRemovePreservesProgress(t *testing.T) {
	current := map[uint64]domain.BookState{7: stateWithProgress(7, 3000)}
	out := domain.MergeBatch(current, normalizedRemove(7, 4000))
	require.Len(t, out.Changed, 1)
	assert.False(t, out.Changed[0].OnShelf)
	assert.Equal(t, uint16(3000), out.Changed[0].PercentBP)
	assert.Equal(t, domain.AppliedClientWins, out.Results[0].Status)
}

func TestMergeRejectsProgressWithoutExistingMetadata(t *testing.T) {
	out := domain.MergeBatch(nil, normalizedProgress(7, 4000))
	assert.Equal(t, domain.InvalidPosition, out.Results[0].Status)
	assert.Empty(t, out.Changed)
}
```

Also cover ADD creation, ADD preserving old progress, REMOVE absent, older operations, identical desired state, invalid percentage, future time, duplicate `op_id`, and conflicting equal timestamps.

- [ ] **Step 2: Run the tests and verify RED**

Run: `go test ./internal/domain`

Expected: FAIL because domain types and functions are undefined.

- [ ] **Step 3: Implement immutable normalization and pure merge functions**

```go
type ItemStatus string

const (
	AppliedClientWins ItemStatus = "APPLIED_CLIENT_WINS"
	MergedServerWins  ItemStatus = "MERGED_SERVER_WINS"
	NoChange          ItemStatus = "NO_CHANGE"
	InvalidTimestamp  ItemStatus = "INVALID_TIMESTAMP"
	InvalidPosition   ItemStatus = "INVALID_POSITION"
)

func EffectiveTime(changedAtMS, clientNowMS, receivedAtMS int64) (int64, error) {
	if changedAtMS <= 0 || clientNowMS <= 0 || changedAtMS > clientNowMS+300_000 {
		return 0, ErrInvalidTimestamp
	}
	return changedAtMS + (receivedAtMS - clientNowMS), nil
}
```

The merge implementation must copy states before mutation, sort operations by book and effective time, return results in original request order, and never use device ID as a tie-breaker.

- [ ] **Step 4: Run tests and verify GREEN**

Run: `go test ./internal/domain`

Expected: PASS, including `go test ./internal/domain -run 'TestMerge|TestNormalize' -count=100`.

- [ ] **Step 5: Commit**

```bash
git add internal/domain
git commit -m "feat: implement upload validation and merge semantics"
```

### Task 3: Dual-Cluster Schema and Migration Utility

**Files:**
- Create: `internal/storage/mysql/cluster.go`
- Create: `internal/storage/mysql/schema.go`
- Create: `internal/storage/mysql/schema_test.go`
- Create: `cmd/bookshelf-migrate/main.go`

**Interfaces:**
- Consumes: `config.Config` and `routing.Route`.
- Produces: `mysql.OpenClusters(ctx, cfg) (map[string]*sql.DB, error)`.
- Produces: `mysql.MigrateCluster(ctx, db) error` and `mysql.ExpectedTables() []string`.

- [ ] **Step 1: Write failing schema-generation tests**

```go
func TestExpectedTables(t *testing.T) {
	tables := mysql.ExpectedTables()
	require.Len(t, tables, 133)
	assert.Contains(t, tables, "user_book_state_000")
	assert.Contains(t, tables, "user_book_state_127")
	assert.Contains(t, tables, "user_sync_clock")
	assert.Contains(t, tables, "outbox_event_03")
}

func TestStateDDLContainsV7ColumnsAndIndexes(t *testing.T) {
	ddl := mysql.StateTableDDL("user_book_state_042")
	for _, required := range []string{"last_read_at", "content_version", "last_device_id", "idx_user_list", "idx_user_delta"} {
		assert.Contains(t, ddl, required)
	}
}
```

- [ ] **Step 2: Run the tests and verify RED**

Run: `go test ./internal/storage/mysql -run 'TestExpectedTables|TestStateDDL'`

Expected: FAIL because schema functions do not exist.

- [ ] **Step 3: Implement complete idempotent DDL and migration execution**

```go
func ExpectedTables() []string {
	tables := make([]string, 0, 133)
	for i := 0; i < 128; i++ {
		tables = append(tables, fmt.Sprintf("user_book_state_%03d", i))
	}
	tables = append(tables, "user_sync_clock")
	for i := 0; i < 4; i++ {
		tables = append(tables, fmt.Sprintf("outbox_event_%02d", i))
	}
	return tables
}
```

DDL must contain every field and index in v7 sections 2.3 through 2.5, use `utf8mb4`, and create a `schema_version` table. The command connects to both configured clusters, migrates them serially, verifies version equality, and exits nonzero on any mismatch.

- [ ] **Step 4: Run tests and verify GREEN**

Run: `go test ./internal/storage/mysql -run 'TestExpectedTables|TestStateDDL'`

Expected: PASS and exactly 133 core table names per cluster.

- [ ] **Step 5: Commit**

```bash
git add internal/storage/mysql/cluster.go internal/storage/mysql/schema.go internal/storage/mysql/schema_test.go cmd/bookshelf-migrate
git commit -m "feat: add dual-cluster schema migration"
```

### Task 4: Consistent-Snapshot Pull Repository

**Files:**
- Create: `internal/storage/mysql/pull.go`
- Create: `internal/storage/mysql/pull_test.go`
- Create: `internal/sync/contracts.go`

**Interfaces:**
- Produces: `(*Repository).EnsureAccount(ctx, route, userID) error`.
- Produces: `(*Repository).LoadPull(ctx, route, userID, clientVersion *uint64) (domain.PullProjection, error)`.
- `domain.PullProjection` contains `Mode`, `TargetVersion`, and a fully materialized ordered `[]BookState`.

- [ ] **Step 1: Write failing SQL-boundary tests with `go-sqlmock`**

```go
func TestLoadPullUsesOneRepeatableReadSnapshot(t *testing.T) {
	db, mock := newMockDB(t)
	mock.ExpectBegin()
	mock.ExpectQuery("SELECT current_cache_ver, min_retained_cache_ver").
		WithArgs(uint16(17), uint64(9)).
		WillReturnRows(sqlmock.NewRows([]string{"current_cache_ver", "min_retained_cache_ver"}).AddRow(4, 1))
	mock.ExpectQuery("last_change_ver > \\? AND last_change_ver <= \\?").
		WithArgs(uint16(17), uint64(9), uint64(2), uint64(4)).
		WillReturnRows(bookStateRows())
	mock.ExpectCommit()

	got, err := mysql.NewRepository().LoadPull(context.Background(), testRouteWithWriter(db), 9, ptr(uint64(2)))
	require.NoError(t, err)
	assert.Equal(t, domain.SyncDelta, got.Mode)
	assert.Equal(t, uint64(4), got.TargetVersion)
}
```

Add cases for missing version, zero, future version, expired version, equal version, FULL excluding tombstones, row scan failure, and commit failure.

- [ ] **Step 2: Run the tests and verify RED**

Run: `go test ./internal/storage/mysql -run TestLoadPull`

Expected: FAIL because `Repository.LoadPull` is undefined.

- [ ] **Step 3: Implement pull projection and account initialization**

```go
func (r *Repository) EnsureAccount(ctx context.Context, route routing.Route, userID uint64) error {
	_, err := route.Writer.ExecContext(ctx, `INSERT IGNORE INTO user_sync_clock
		(slot_id,user_id,current_cache_ver,min_retained_cache_ver,updated_at)
		VALUES (?,?,0,0,NOW(3))`, route.SlotID, userID)
	return err
}
```

`LoadPull` must use `sql.LevelRepeatableRead` with `ReadOnly: true`, perform the clock read before the state read, include `slot_id + user_id` in every query, add `book_id ASC` as the tie-breaker, close rows before commit, and return no partially scanned projection.

- [ ] **Step 4: Run tests and verify GREEN**

Run: `go test ./internal/storage/mysql -run 'TestLoadPull|TestEnsureAccount'`

Expected: PASS and `sqlmock.ExpectationsWereMet()` succeeds in every test.

- [ ] **Step 5: Commit**

```bash
git add internal/storage/mysql/pull.go internal/storage/mysql/pull_test.go internal/sync/contracts.go internal/domain/model.go
git commit -m "feat: implement consistent snapshot pull repository"
```

### Task 5: Immutable Redis Pagination Sessions

**Files:**
- Create: `internal/session/redis/codec.go`
- Create: `internal/session/redis/codec_test.go`
- Create: `internal/session/redis/store.go`
- Create: `internal/session/redis/store_test.go`
- Create: `internal/session/redis/pull_next_page.lua`

**Interfaces:**
- Produces: `(*Store).Create(ctx, identity, projection, pageSize) (domain.PullPage, error)`.
- Produces: `(*Store).Next(ctx, identity, syncID string, page int) (domain.PullPage, error)`.
- Errors map to `SYNC_SESSION_EXPIRED`, `SYNC_SESSION_FORBIDDEN`, `SYNC_SESSION_CORRUPTED`, `PAGE_OUT_OF_ORDER`, and `SYNC_RESULT_TOO_LARGE`.

- [ ] **Step 1: Write failing codec and Redis behavior tests**

```go
func TestCodecRoundTrip(t *testing.T) {
	want := domain.PullPagePayload{Mode: domain.SyncFull, Items: threeStates()}
	encoded, err := redisstore.EncodePage(want)
	require.NoError(t, err)
	got, err := redisstore.DecodePage(encoded)
	require.NoError(t, err)
	assert.Equal(t, want, got)
}

func TestNextAllowsOnlyExpectedOrPreviousPage(t *testing.T) {
	store := newMiniRedisStore(t)
	first := createThreePageSession(t, store)
	_, err := store.Next(ctx, identity, first.SyncID, 3)
	assert.ErrorIs(t, err, domain.ErrPageOutOfOrder)
	page2 := mustNext(t, store, first.SyncID, 2)
	assert.Equal(t, page2, mustNext(t, store, first.SyncID, 2))
}
```

- [ ] **Step 2: Run tests and verify RED**

Run: `go test ./internal/session/redis`

Expected: FAIL because codec, store, and embedded script are absent.

- [ ] **Step 3: Implement Zstandard codec, atomic creation, and exact v7 Lua CAS**

```go
//go:embed pull_next_page.lua
var pullNextPageScript string

const (
	SessionTTL      = 5 * time.Minute
	MaxSessionBytes = 4 << 20
	MaxPageItems    = 200
)
```

`Create` must pre-encode every page, reject totals over 4 MiB before Redis writes, use `TxPipelined` for `HSET + PEXPIRE`, initialize `last_served_page=1`, and return the first page only after `EXEC` succeeds. `Next` must parse every Lua response length defensively and never renew TTL.

- [ ] **Step 4: Run tests and verify GREEN**

Run: `go test ./internal/session/redis`

Expected: PASS against an in-memory Redis server with Lua support for round-trip, size limit, ownership, replay, skip, expiration, corruption, and last-page version cases. Task 10 repeats protocol checks against Redis 7.

- [ ] **Step 5: Commit**

```bash
git add internal/session/redis internal/domain/model.go
git commit -m "feat: add immutable redis pull sessions"
```

### Task 6: Atomic Upload Repository and Transactional Outbox

**Files:**
- Create: `internal/storage/mysql/upload.go`
- Create: `internal/storage/mysql/upload_test.go`
- Create: `internal/storage/mysql/outbox.go`
- Create: `internal/storage/mysql/outbox_test.go`

**Interfaces:**
- Consumes: `domain.NormalizedUpload`, `domain.MergeBatch`, and `routing.Route`.
- Produces: `(*Repository).Upload(ctx, route, userID, upload) (domain.UploadOutcome, error)`.
- Produces: `Claim`, `MarkSent`, and `MarkFailed` methods used by Task 8.

- [ ] **Step 1: Write failing transaction tests**

```go
func TestUploadCommitsStateVersionAndOneOutbox(t *testing.T) {
	db, mock := newMockDB(t)
	mock.ExpectBegin()
	mock.ExpectQuery("FOR UPDATE NOWAIT").WillReturnRows(versionRows(8))
	mock.ExpectQuery("book_id IN").WillReturnRows(bookStateRows())
	mock.ExpectExec("INSERT INTO user_book_state_042").WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectExec("UPDATE user_sync_clock").WithArgs(uint64(9), uint16(17), uint64(9), uint64(8)).WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectExec("INSERT INTO outbox_event_01").WillReturnResult(sqlmock.NewResult(1, 1))
	mock.ExpectCommit()

	got, err := mysql.NewRepository(db).Upload(ctx, testRoute(), 9, normalizedAdd())
	require.NoError(t, err)
	assert.Equal(t, uint64(9), got.CacheVersion)
}
```

Add tests for NOWAIT mapping, stale version rollback, all-no-change without version/Outbox writes, 51 changes producing two Upserts, version update affecting zero rows, Outbox insert failure rollback, and commit error mapping to commit-unknown.

- [ ] **Step 2: Run the tests and verify RED**

Run: `go test ./internal/storage/mysql -run 'TestUpload|TestOutbox'`

Expected: FAIL because upload and Outbox methods do not exist.

- [ ] **Step 3: Implement the locked upload transaction and complete-field Upsert**

```go
tx, err := route.Writer.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
if err != nil { return domain.UploadOutcome{}, err }
defer tx.Rollback()

currentVer, err := lockVersionNowait(ctx, tx, route.SlotID, userID)
if err != nil { return domain.UploadOutcome{}, mapLockError(err) }
if currentVer != upload.CacheVersion { return domain.UploadOutcome{}, domain.ErrCacheVersionStale }
```

Read distinct books once, call the pure merge, Upsert all v7 state fields in chunks of 50 ordered by book ID, CAS the clock from current to next version, insert one UUIDv7 Outbox event with a redacted change summary, and commit. No-change commits without clock or Outbox mutations.

- [ ] **Step 4: Run tests and verify GREEN**

Run: `go test ./internal/storage/mysql -run 'TestUpload|TestOutbox'`

Expected: PASS with all expected transaction ordering and rollback assertions.

- [ ] **Step 5: Commit**

```bash
git add internal/storage/mysql/upload.go internal/storage/mysql/upload_test.go internal/storage/mysql/outbox.go internal/storage/mysql/outbox_test.go
git commit -m "feat: implement atomic upload and transactional outbox"
```

### Task 7: Sync Service and HTTP API

**Files:**
- Create: `internal/sync/service.go`
- Create: `internal/sync/service_test.go`
- Create: `internal/transport/httpapi/identity.go`
- Create: `internal/transport/httpapi/handler.go`
- Create: `internal/transport/httpapi/errors.go`
- Create: `internal/transport/httpapi/handler_test.go`
- Create: `internal/observability/metrics.go`

**Interfaces:**
- Consumes: router, MySQL repository, Redis session store, and domain normalization.
- Produces: `shelfsync.Service.Pull(ctx, Identity, PullRequest)` and `Upload(ctx, Identity, UploadRequest)`.
- Produces: `httpapi.NewHandler(service, identityProvider, metrics) http.Handler`.

- [ ] **Step 1: Write failing orchestration and HTTP contract tests**

```go
func TestPullMultiPageDoesNotExposeVersionOnFirstPage(t *testing.T) {
	service := newServiceWithProjection(t, 201, 12)
	got, err := service.Pull(ctx, identity, shelfsync.PullRequest{Page: 1, Limit: 200})
	require.NoError(t, err)
	assert.Empty(t, got.CacheVersion)
	assert.Equal(t, 2, *got.NextPage)
}

func TestUpdateRejectsBodyDeviceMismatch(t *testing.T) {
	h := newHTTPTestHandler(t)
	req := authenticatedRequest(http.MethodPost, "/api/v1/shelf/update?cache_ver=0", uploadJSONWithOtherDevice())
	res := httptest.NewRecorder()
	h.ServeHTTP(res, req)
	assert.Equal(t, http.StatusForbidden, res.Code)
}
```

Cover decimal-string IDs, strict unknown fields, body limits, first/next-page parameter exclusivity, every stable error mapping, request IDs, server time, item results, liveness, readiness, and metrics.

- [ ] **Step 2: Run the tests and verify RED**

Run: `go test ./internal/sync ./internal/transport/httpapi ./internal/observability`

Expected: FAIL because service, handler, identity, and metrics packages do not exist.

- [ ] **Step 3: Implement orchestration and standard-library HTTP routes**

```go
mux := http.NewServeMux()
mux.HandleFunc("GET /api/v1/shelf/list", h.pull)
mux.HandleFunc("POST /api/v1/shelf/update", h.upload)
mux.HandleFunc("GET /health/live", h.live)
mux.HandleFunc("GET /health/ready", h.ready)
mux.Handle("GET /metrics", promhttp.HandlerFor(registry, promhttp.HandlerOpts{}))
```

Use `json.Decoder.DisallowUnknownFields`, a 1 MiB body limit, decimal string parsers, UUID validation, request/trace middleware, structured logging, and centralized error responses. `Pull` must call `EnsureAccount` before first-page reads; Redis is used only when projection length exceeds the requested page size.

- [ ] **Step 4: Run tests and verify GREEN**

Run: `go test ./internal/sync ./internal/transport/httpapi ./internal/observability`

Expected: PASS for the full HTTP response matrix and use-case calls.

- [ ] **Step 5: Commit**

```bash
git add internal/sync internal/transport/httpapi internal/observability
git commit -m "feat: expose bookshelf sync HTTP API"
```

### Task 8: Outbox Relay and Kafka Publishing

**Files:**
- Create: `internal/messaging/kafka/publisher.go`
- Create: `internal/messaging/kafka/publisher_test.go`
- Create: `internal/relay/relay.go`
- Create: `internal/relay/relay_test.go`

**Interfaces:**
- Consumes: `OutboxStore.Claim`, `MarkSent`, `MarkFailed` and `Publisher.Publish`.
- Produces: `relay.Run(ctx) error`, with one bounded worker per cluster/table pair.

- [ ] **Step 1: Write failing lease, retry, and publication tests**

```go
func TestRelayMarksSentOnlyAfterBothTopics(t *testing.T) {
	store := &fakeStore{events: []domain.OutboxEvent{event(7)}}
	publisher := &fakePublisher{}
	r := relay.New(store, publisher, testRelayConfig())
	require.NoError(t, r.RunOnce(ctx, "cluster-00", "outbox_event_00"))
	assert.Equal(t, []string{"bookshelf.state.changed.v1", "bookshelf.audit.v1"}, publisher.topics)
	assert.Equal(t, []uuid.UUID{store.events[0].EventID}, store.sent)
}

func TestRelayRetriesBothTopicsAfterPartialFailure(t *testing.T) {
	store := &fakeStore{events: []domain.OutboxEvent{event(7)}}
	publisher := &fakePublisher{failTopic: "bookshelf.audit.v1"}
	r := relay.New(store, publisher, testRelayConfig())
	require.NoError(t, r.RunOnce(ctx, "cluster-00", "outbox_event_00"))
	assert.Len(t, store.failed, 1)
	assert.Equal(t, 1, store.failed[0].RetryCount)
}
```

Cover expired PROCESSING claims, exponential backoff bounds, DEAD transition, context cancellation, no database transaction during publish, Kafka key equal to decimal user ID, and event ID header.

- [ ] **Step 2: Run the tests and verify RED**

Run: `go test ./internal/relay ./internal/messaging/kafka`

Expected: FAIL because Relay and publisher are undefined.

- [ ] **Step 3: Implement short-lease claims and franz-go publishing**

```go
for _, topic := range []string{"bookshelf.state.changed.v1", "bookshelf.audit.v1"} {
	if err := r.publisher.Publish(ctx, topic, strconv.FormatUint(event.UserID, 10), event); err != nil {
		return r.store.MarkFailed(ctx, event, r.nextAttempt(event, err))
	}
}
return r.store.MarkSent(ctx, event.EventID, r.clock.Now())
```

MySQL `Claim` must select PENDING and expired PROCESSING rows using `FOR UPDATE SKIP LOCKED`, update lease fields, and commit before returning event payloads. Error text persisted in `last_error_code` must be a stable category, never a broker address or raw payload.

- [ ] **Step 4: Run tests and verify GREEN**

Run: `go test ./internal/relay ./internal/messaging/kafka`

Expected: PASS, including deterministic backoff tests using an injected clock and jitter source.

- [ ] **Step 5: Commit**

```bash
git add internal/relay internal/messaging/kafka internal/storage/mysql/outbox.go
git commit -m "feat: publish outbox events with leased relay workers"
```

### Task 9: Process Wiring and Local Infrastructure

**Files:**
- Create: `cmd/bookshelf-api/main.go`
- Create: `cmd/bookshelf-api/main_test.go`
- Create: `cmd/outbox-relay/main.go`
- Create: `cmd/outbox-relay/main_test.go`
- Create: `deploy/Dockerfile`
- Create: `deploy/compose.yaml`
- Create: `.env.example`
- Create: `Makefile`

**Interfaces:**
- Consumes all earlier packages.
- Produces three buildable binaries and a Compose environment with MySQL cluster-00, MySQL cluster-01, Redis, Kafka, API, and Relay.

- [ ] **Step 1: Write failing lifecycle and Compose assertions**

```go
func TestAPIRunStopsAfterContextCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	deps := successfulFakeDependencies()
	done := make(chan error, 1)
	go func() { done <- run(ctx, testConfig(), deps) }()
	cancel()
	assert.NoError(t, <-done)
}
```

Add a shell assertion that `docker compose -f deploy/compose.yaml config --services` returns exactly `mysql-00`, `mysql-01`, `redis`, `kafka`, `migrate`, `api`, and `relay`.

- [ ] **Step 2: Run tests and verify RED**

Run: `go test ./cmd/... && docker compose -f deploy/compose.yaml config`

Expected: FAIL because commands and Compose configuration are absent.

- [ ] **Step 3: Wire processes, graceful shutdown, health checks, and images**

```go
ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
defer stop()

server := &http.Server{
	Addr: cfg.HTTPAddr, Handler: handler,
	ReadHeaderTimeout: 5 * time.Second,
	ReadTimeout: 15 * time.Second,
	WriteTimeout: 30 * time.Second,
	IdleTimeout: 60 * time.Second,
}
```

Compose must use MySQL 8 health checks, Redis 7, a single-node Kafka KRaft broker, migration completion as an API/Relay prerequisite, named volumes, and no embedded production secrets. The Makefile must expose `build`, `test`, `test-race`, `test-integration`, `up`, `down`, `migrate`, and `smoke`.

- [ ] **Step 4: Run tests and verify GREEN**

Run: `go test ./cmd/... && docker compose -f deploy/compose.yaml config`

Expected: PASS and Compose reports all seven services without interpolation warnings.

- [ ] **Step 5: Commit**

```bash
git add cmd deploy .env.example Makefile
git commit -m "feat: wire services and local infrastructure"
```

### Task 10: Integration, Failure, Smoke, Load, and Documentation

**Files:**
- Create: `tests/integration/mysql_test.go`
- Create: `tests/integration/redis_test.go`
- Create: `tests/integration/http_test.go`
- Create: `tests/integration/relay_test.go`
- Create: `tests/integration/failure_test.go`
- Create: `scripts/smoke.sh`
- Create: `scripts/load.js`
- Create: `README.md`

**Interfaces:**
- Consumes the Compose environment and public HTTP API only.
- Produces evidence for schema count, transactions, pagination, concurrency, relay, dependency failure, and developer onboarding.

- [ ] **Step 1: Write failing integration tests and smoke assertions**

```go
//go:build integration

func TestFullDeltaTombstoneLifecycle(t *testing.T) {
	client := newAPIClient(t)
	assertVersion(t, client.Pull(nil), 0)
	assertApplied(t, client.Upload(0, addBook(1001, 1000)), 1)
	assertFullContains(t, client.Pull(nil), 1001)
	assertApplied(t, client.Upload(1, removeBook(1001, 2000)), 2)
	assertDeltaTombstone(t, client.Pull(ptr(uint64(1))), 1001, 2)
}

func TestConcurrentUploadsYieldBusyOrStaleWithoutPartialWrites(t *testing.T) {
	results := uploadConcurrently(t, sameUserRequestsAtVersion(0))
	assertExactlyOneApplied(t, results)
	assertOtherBusyOrStale(t, results)
	assertSingleOutboxAndVersion(t, 1)
}
```

The smoke script must create 201 ADD operations in two upload batches, pull three pages with `limit=100`, replay page 2, reject page 4, remove one book, verify a DELTA tombstone, and observe the matching Kafka event.

- [ ] **Step 2: Run tests and verify RED**

Run: `docker compose -f deploy/compose.yaml up -d --build && go test -tags=integration ./tests/integration/...`

Expected: at least one assertion fails until real infrastructure behavior and helpers are complete; record the exact failing assertion before changing production code.

- [ ] **Step 3: Implement integration helpers, fault injection, load script, and README**

```javascript
export default function () {
  const headers = {
    'X-User-ID': String(__VU),
    'X-Device-ID': '00000000-0000-4000-8000-000000000001',
  };
  const pull = http.get(`${__ENV.BASE_URL}/api/v1/shelf/list?page=1&limit=200`, { headers });
  check(pull, { 'pull succeeds': (r) => r.status === 200 });
}
```

Failure tests must pause Redis during a multi-page request, pause Kafka during a successful upload, restart Relay to recover an expired lease, and inject a repository commit error to prove the HTTP layer returns a result-unknown 503. README commands must start from `cp .env.example .env`, explain local trusted headers, show curl examples, document every verification command, and state that local load results do not prove the PolarDB 35000 SQL QPS target.

- [ ] **Step 4: Run the complete verification matrix and verify GREEN**

Run:

```bash
gofmt -w cmd internal tests
go test ./...
go test -race ./...
go test -tags=integration ./...
docker compose -f deploy/compose.yaml config
make smoke
```

Expected: every command exits 0; smoke observes an Outbox-derived Kafka event; `git status --short` contains only intended tracked changes.

- [ ] **Step 5: Commit**

```bash
git add tests scripts README.md cmd internal deploy Makefile go.mod go.sum
git commit -m "test: verify cloud bookshelf v7 end to end"
```

## Final Requirement Audit

- [ ] Confirm `go test ./...` and `go test -race ./...` pass from a clean checkout.
- [ ] Confirm integration tests query both MySQL instances and count 133 core tables per instance.
- [ ] Confirm integration evidence covers FULL, empty DELTA, DELTA tombstones, immutable pagination, upload CAS, NOWAIT contention, atomic Outbox, Kafka retry, and Redis/Kafka failure boundaries.
- [ ] Confirm `rg 'Redis|redis' internal` shows no account version, user lock, upload idempotency, or refresh frequency state.
- [ ] Confirm API responses never include `cache_ver` before the final pull page.
- [ ] Confirm Kafka publish calls occur only after Outbox claim transactions commit.
- [ ] Confirm README reproduces build, migration, startup, API calls, test, smoke, and load workflows.
