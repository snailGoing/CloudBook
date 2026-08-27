# Task 4 Report: Consistent-Snapshot Pull Repository

## Files

- `go.mod`
- `go.sum`
- `internal/domain/model.go`
- `internal/sync/contracts.go`
- `internal/storage/mysql/pull.go`
- `internal/storage/mysql/pull_test.go`

## TDD Evidence

RED command:

```text
$ go test ./internal/storage/mysql -run TestLoadPull
# github.com/snailGoing/CloudBook/internal/storage/mysql_test [github.com/snailGoing/CloudBook/internal/storage/mysql.test]
internal/storage/mysql/pull_test.go:36:20: undefined: mysql.NewRepository
internal/storage/mysql/pull_test.go:40:24: undefined: domain.SyncDelta
internal/storage/mysql/pull_test.go:41:62: undefined: domain.SyncDelta
internal/storage/mysql/pull_test.go:77:22: undefined: mysql.NewRepository
internal/storage/mysql/pull_test.go:81:26: undefined: domain.SyncDelta
internal/storage/mysql/pull_test.go:100:20: undefined: mysql.NewRepository
internal/storage/mysql/pull_test.go:104:24: undefined: domain.SyncFull
internal/storage/mysql/pull_test.go:128:20: undefined: mysql.NewRepository
internal/storage/mysql/pull_test.go:132:20: undefined: domain.PullProjection
internal/storage/mysql/pull_test.go:147:20: undefined: mysql.NewRepository
internal/storage/mysql/pull_test.go:147:20: too many errors
FAIL    github.com/snailGoing/CloudBook/internal/storage/mysql [build failed]
FAIL
```

GREEN command:

```text
$ go test ./internal/storage/mysql -run 'TestLoadPull|TestEnsureAccount'
ok      github.com/snailGoing/CloudBook/internal/storage/mysql    0.704s
```

Full suite:

```text
$ go test ./...
?       github.com/snailGoing/CloudBook/cmd/bookshelf-migrate     [no test files]
?       github.com/snailGoing/CloudBook/internal/sync     [no test files]
ok      github.com/snailGoing/CloudBook/internal/config    0.639s
ok      github.com/snailGoing/CloudBook/internal/domain    1.396s
ok      github.com/snailGoing/CloudBook/internal/routing   1.008s
ok      github.com/snailGoing/CloudBook/internal/storage/mysql    1.665s
```

Race suite:

```text
$ go test -race ./...
?       github.com/snailGoing/CloudBook/cmd/bookshelf-migrate     [no test files]
?       github.com/snailGoing/CloudBook/internal/sync     [no test files]
ok      github.com/snailGoing/CloudBook/internal/config    1.813s
ok      github.com/snailGoing/CloudBook/internal/domain    2.234s
ok      github.com/snailGoing/CloudBook/internal/routing   1.438s
ok      github.com/snailGoing/CloudBook/internal/storage/mysql    2.391s
```

## Self-Review

- `Repository` is connectionless; every operation uses `routing.Route.Writer`.
- `LoadPull` starts a read-only `REPEATABLE READ` transaction, reads the clock before state, and commits only after all rows have been scanned and explicitly closed.
- Clock and state queries constrain both `slot_id` and `user_id`; the only state table identifier is the routed `StateTable`.
- Equal client and target versions return an empty DELTA before FULL fallback, including `0 == 0`.
- Missing, non-equal zero, future, and expired client versions return FULL. Valid old versions return DELTA.
- FULL filters tombstones; DELTA selects version-bounded final states and can include tombstones. Both queries include deterministic `last_changed_at_ms DESC, book_id ASC` ordering.
- SQL-boundary tests verify query ordering, bindings, row closure, rollback on row failure, no partial returned projection, commit failure behavior, and clock initialization.

## Concerns

- `go-sqlmock` verifies transaction/query sequencing but does not expose `sql.TxOptions` for direct assertion. The implementation passes `sql.LevelRepeatableRead` and `ReadOnly: true` directly to `BeginTx`; an integration test against MySQL remains the appropriate verification of server-level snapshot semantics.
