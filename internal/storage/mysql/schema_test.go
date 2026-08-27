package mysql_test

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"io"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/snailGoing/CloudBook/internal/storage/mysql"
)

func TestExpectedTablesReturnsAllCoreTablesInStableOrder(t *testing.T) {
	// This fails if a core table is omitted, duplicated, or its generated name is wrong.
	tables := mysql.ExpectedTables()
	if len(tables) != 133 {
		t.Fatalf("ExpectedTables() returned %d tables, want 133", len(tables))
	}
	if tables[0] != "user_book_state_000" || tables[127] != "user_book_state_127" {
		t.Fatalf("state table boundary names = %q, %q", tables[0], tables[127])
	}
	if tables[128] != "user_sync_clock" {
		t.Fatalf("clock table = %q, want user_sync_clock", tables[128])
	}
	for offset, want := range []string{"outbox_event_00", "outbox_event_01", "outbox_event_02", "outbox_event_03"} {
		if got := tables[129+offset]; got != want {
			t.Fatalf("outbox table %d = %q, want %q", offset, got, want)
		}
	}
}

func TestStateTableDDLDefinesV7StorageContract(t *testing.T) {
	// This fails when a state value cannot be persisted or a pull query loses its required index.
	ddl := mysql.StateTableDDL("user_book_state_042")
	for _, required := range []string{
		"CREATE TABLE IF NOT EXISTS `user_book_state_042`",
		"slot_id SMALLINT UNSIGNED NOT NULL",
		"user_id BIGINT UNSIGNED NOT NULL",
		"book_id BIGINT UNSIGNED NOT NULL",
		"book_name VARCHAR(255) NOT NULL",
		"author VARCHAR(255) NOT NULL",
		"cover_uri VARCHAR(512) NULL",
		"shelf_status TINYINT UNSIGNED NOT NULL",
		"added_at DATETIME(3) NULL",
		"removed_at DATETIME(3) NULL",
		"last_read_at DATETIME(3) NULL",
		"chapter_id BIGINT UNSIGNED NULL",
		"chapter_order INT UNSIGNED NULL",
		"content_version BIGINT UNSIGNED NULL",
		"anchor_id VARCHAR(64) NULL",
		"anchor_offset INT UNSIGNED NULL",
		"percent_bp SMALLINT UNSIGNED NOT NULL",
		"last_op_type TINYINT UNSIGNED NOT NULL",
		"last_changed_at_ms BIGINT UNSIGNED NOT NULL",
		"last_device_id BINARY(16) NOT NULL",
		"last_change_ver BIGINT UNSIGNED NOT NULL",
		"updated_at DATETIME(3) NOT NULL",
		"PRIMARY KEY (slot_id, user_id, book_id)",
		"KEY idx_user_list (slot_id, user_id, shelf_status, last_changed_at_ms DESC)",
		"KEY idx_user_delta (slot_id, user_id, last_change_ver)",
		"DEFAULT CHARSET=utf8mb4",
	} {
		if !strings.Contains(ddl, required) {
			t.Errorf("StateTableDDL missing %q\nDDL:\n%s", required, ddl)
		}
	}
}

func TestClockAndOutboxDDLDefineV7StorageContracts(t *testing.T) {
	// This fails when account-version or relay state required by later transactions cannot be stored.
	clockDDL := mysql.SyncClockDDL()
	for _, required := range []string{
		"CREATE TABLE IF NOT EXISTS `user_sync_clock`",
		"current_cache_ver BIGINT UNSIGNED NOT NULL DEFAULT 0",
		"min_retained_cache_ver BIGINT UNSIGNED NOT NULL DEFAULT 0",
		"PRIMARY KEY (slot_id, user_id)",
		"DEFAULT CHARSET=utf8mb4",
	} {
		if !strings.Contains(clockDDL, required) {
			t.Errorf("SyncClockDDL missing %q\nDDL:\n%s", required, clockDDL)
		}
	}

	outboxDDL := mysql.OutboxTableDDL("outbox_event_03")
	for _, required := range []string{
		"CREATE TABLE IF NOT EXISTS `outbox_event_03`",
		"event_id BINARY(16) NOT NULL",
		"slot_id SMALLINT UNSIGNED NOT NULL",
		"user_id BIGINT UNSIGNED NOT NULL",
		"cache_ver BIGINT UNSIGNED NOT NULL",
		"trace_id BINARY(16) NOT NULL",
		"source_device_id BINARY(16) NOT NULL",
		"payload JSON NOT NULL",
		"status TINYINT UNSIGNED NOT NULL",
		"retry_count SMALLINT UNSIGNED NOT NULL",
		"available_at DATETIME(3) NOT NULL",
		"last_error_code VARCHAR(64) NULL",
		"created_at DATETIME(3) NOT NULL",
		"published_at DATETIME(3) NULL",
		"PRIMARY KEY (event_id)",
		"KEY idx_outbox_relay (status, available_at, event_id)",
		"KEY idx_outbox_user_ver (slot_id, user_id, cache_ver)",
		"DEFAULT CHARSET=utf8mb4",
	} {
		if !strings.Contains(outboxDDL, required) {
			t.Errorf("OutboxTableDDL missing %q\nDDL:\n%s", required, outboxDDL)
		}
	}
}

func TestMigrateClusterCreatesSchemaAndEveryCoreTable(t *testing.T) {
	// This fails if migration skips a core table, stops being repeatable, or omits its version marker.
	recording := &migrationRecording{}
	db := openMigrationRecordingDB(t, recording)

	if err := mysql.MigrateCluster(context.Background(), db); err != nil {
		t.Fatalf("MigrateCluster() error = %v", err)
	}

	statements := recording.statementsSnapshot()
	if len(statements) != 135 {
		t.Fatalf("MigrateCluster() executed %d statements, want 135", len(statements))
	}
	for _, required := range []string{
		"CREATE TABLE IF NOT EXISTS `schema_version`",
		"CREATE TABLE IF NOT EXISTS `user_book_state_000`",
		"CREATE TABLE IF NOT EXISTS `user_book_state_127`",
		"CREATE TABLE IF NOT EXISTS `user_sync_clock`",
		"CREATE TABLE IF NOT EXISTS `outbox_event_03`",
		"INSERT IGNORE INTO `schema_version`",
	} {
		if !containsStatement(statements, required) {
			t.Errorf("MigrateCluster() did not execute statement containing %q", required)
		}
	}
}

func TestSchemaVersionReadsNewestAppliedVersion(t *testing.T) {
	// This fails if the dual-cluster utility compares a stale or arbitrary schema version.
	recording := &migrationRecording{version: 7}
	db := openMigrationRecordingDB(t, recording)

	version, err := mysql.SchemaVersion(context.Background(), db)
	if err != nil {
		t.Fatalf("SchemaVersion() error = %v", err)
	}
	if version != 7 {
		t.Fatalf("SchemaVersion() = %d, want 7", version)
	}
}

const migrationDriverName = "cloud-bookshelf-migration-recording"

var registerMigrationDriver sync.Once

func openMigrationRecordingDB(t *testing.T, recording *migrationRecording) *sql.DB {
	t.Helper()
	registerMigrationDriver.Do(func() {
		sql.Register(migrationDriverName, migrationDriver{})
	})
	migrationDriverState.Store(recording)
	db, err := sql.Open(migrationDriverName, "")
	if err != nil {
		t.Fatalf("sql.Open() error = %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })
	return db
}

type migrationDriver struct{}

func (migrationDriver) Open(string) (driver.Conn, error) {
	recording, _ := migrationDriverState.Load().(*migrationRecording)
	return &migrationConn{recording: recording}, nil
}

var migrationDriverState atomic.Value

type migrationConn struct {
	recording *migrationRecording
}

func (*migrationConn) Prepare(string) (driver.Stmt, error) { return nil, driver.ErrSkip }
func (*migrationConn) Close() error                        { return nil }
func (*migrationConn) Begin() (driver.Tx, error)           { return nil, driver.ErrSkip }

func (c *migrationConn) ExecContext(_ context.Context, query string, _ []driver.NamedValue) (driver.Result, error) {
	c.recording.addStatement(query)
	return driver.RowsAffected(1), nil
}

func (c *migrationConn) QueryContext(_ context.Context, query string, _ []driver.NamedValue) (driver.Rows, error) {
	c.recording.addStatement(query)
	return &migrationRows{version: c.recording.version}, nil
}

type migrationRows struct {
	version uint
	sent    bool
}

func (*migrationRows) Columns() []string { return []string{"version"} }
func (*migrationRows) Close() error      { return nil }
func (r *migrationRows) Next(dest []driver.Value) error {
	if r.sent {
		return io.EOF
	}
	r.sent = true
	dest[0] = r.version
	return nil
}

type migrationRecording struct {
	mu         sync.Mutex
	statements []string
	version    uint
}

func (r *migrationRecording) addStatement(statement string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.statements = append(r.statements, statement)
}

func (r *migrationRecording) statementsSnapshot() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]string(nil), r.statements...)
}

func containsStatement(statements []string, required string) bool {
	for _, statement := range statements {
		if strings.Contains(statement, required) {
			return true
		}
	}
	return false
}
