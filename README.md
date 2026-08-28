# Cloud Bookshelf v7

Cloud Bookshelf v7 is a sharded bookshelf synchronization service. The local
stack runs two MySQL 8 clusters, Redis 7, a single-node Kafka KRaft broker, the
HTTP API, the schema migrator, and the transactional Outbox relay.

## Local Setup

Local development requires Go 1.23, Docker Compose, `curl`, and `jq`. Install
`k6` only when running the optional load workflow.

Start by creating the local environment file:

```bash
cp .env.example .env
```

The example contains development-only credentials and enables
`DEV_TRUSTED_HEADERS=true`. In this mode the API trusts `X-User-ID` and
`X-Device-ID`; deploy behind an authenticated gateway and disable trusted
headers outside local development.

Build the Go binaries and application images, then start the stack:

```bash
make build
docker compose -f deploy/compose.yaml build
docker compose -f deploy/compose.yaml up -d
docker compose -f deploy/compose.yaml ps
curl --fail http://127.0.0.1:8080/health/ready
```

The Compose `migrate` service runs before API and Relay startup. Migration is
idempotent; this command can be run twice to verify that property:

```bash
docker compose -f deploy/compose.yaml run --rm migrate
docker compose -f deploy/compose.yaml run --rm migrate
```

To run the migrator directly from the host, export the host DSNs first:

```bash
export MYSQL_CLUSTER_0_DSN='bookshelf:bookshelf-local-app@tcp(127.0.0.1:33060)/bookshelf'
export MYSQL_CLUSTER_1_DSN='bookshelf:bookshelf-local-app@tcp(127.0.0.1:33061)/bookshelf'
make migrate
```

Stop only this Compose project without deleting its named volumes:

```bash
docker compose -f deploy/compose.yaml down
```

## API Examples

The first pull lazily creates the account clock and returns a decimal
`cache_ver` string:

```bash
curl --fail --get 'http://127.0.0.1:8080/api/v1/shelf/list' \
  -H 'X-User-ID: 1001' \
  -H 'X-Device-ID: 00000000-0000-4000-8000-000000000001' \
  --data-urlencode 'page=1' \
  --data-urlencode 'limit=200'
```

Upload an ADD using that version:

```bash
now_ms=$(($(date +%s) * 1000))
curl --fail 'http://127.0.0.1:8080/api/v1/shelf/update?cache_ver=0' \
  -H 'Content-Type: application/json' \
  -H 'X-User-ID: 1001' \
  -H 'X-Device-ID: 00000000-0000-4000-8000-000000000001' \
  --data "{\"device_id\":\"00000000-0000-4000-8000-000000000001\",\"client_now_ms\":$now_ms,\"items\":[{\"op_id\":\"00000000-0000-4000-8000-000000000101\",\"book_id\":\"42\",\"type\":\"ADD\",\"changed_at_ms\":$now_ms,\"book_name\":\"The Left Hand of Darkness\",\"author\":\"Ursula K. Le Guin\"}]}"
```

Pull a DELTA from a known version:

```bash
curl --fail --get 'http://127.0.0.1:8080/api/v1/shelf/list' \
  -H 'X-User-ID: 1001' \
  -H 'X-Device-ID: 00000000-0000-4000-8000-000000000001' \
  --data-urlencode 'page=1' \
  --data-urlencode 'limit=200' \
  --data-urlencode 'cache_ver=0'
```

For a multi-page response, use only the returned `sync_id` and `next_page` on
subsequent requests. `cache_ver` appears only on the final page.

## Verification

Run the complete local verification matrix from the repository root:

```bash
gofmt -w cmd internal tests
go test ./...
go test -race ./...
go test -tags=integration ./...
go vet ./...
docker compose -f deploy/compose.yaml config
make test-integration
make smoke
```

Integration tests use the real Compose dependencies through local-only ports.
The defaults can be overridden with `BOOKSHELF_BASE_URL`,
`MYSQL_CLUSTER_0_TEST_DSN`, `MYSQL_CLUSTER_1_TEST_DSN`, `REDIS_TEST_ADDR`, and
`KAFKA_TEST_BROKERS`. Tests create unique user, device, and event identifiers
and remove only rows and Redis data they own. Failure tests pause shared
services serially and always restore them during cleanup.

Run the intended public pull-path benchmark:

```bash
go test -tags=integration ./tests/integration -run '^$' -bench BenchmarkPublicPullSinglePage -benchtime=2s
```

Run the k6 workload with a local k6 installation:

```bash
BASE_URL=http://127.0.0.1:8080 VUS=10 DURATION=30s k6 run scripts/load.js
```

The benchmark and k6 output report local API latency and throughput. MySQL
statement metrics, upload lock-conflict metrics, and Outbox backlog must also be
observed during capacity testing. Local Docker results validate the workflow
and functional behavior only; they do not prove the PolarDB target of 35,000
SQL QPS per cluster.

## Operational Boundaries

MySQL is the source of truth for cache versions, sync locking, state, and
Outbox events. Redis stores only immutable five-minute pagination sessions.
Kafka is asynchronous: an upload succeeds after the MySQL state/version/Outbox
transaction commits, even while Kafka is unavailable. Relay publishes each
committed event to `bookshelf.state.changed.v1` and `bookshelf.audit.v1` with
at-least-once delivery, so consumers deduplicate by `event_id`.
