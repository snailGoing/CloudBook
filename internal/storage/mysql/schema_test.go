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
		"claim_token BINARY(16) NULL",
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
	switch {
	case strings.Contains(query, "SELECT COUNT(*) FROM information_schema.columns"):
		return newMigrationRows([]string{"COUNT(*)"}, []driver.Value{int64(1)}), nil
	case strings.Contains(query, "FROM information_schema.tables"):
		return migrationTableRows(), nil
	case strings.Contains(query, "FROM information_schema.columns"):
		return migrationColumnRows(), nil
	case strings.Contains(query, "FROM information_schema.statistics"):
		return migrationIndexRows(), nil
	default:
		return newMigrationRows([]string{"version"}, []driver.Value{int64(c.recording.version)}), nil
	}
}

type migrationRows struct {
	columns []string
	values  [][]driver.Value
	next    int
}

func (r *migrationRows) Columns() []string { return r.columns }
func (*migrationRows) Close() error        { return nil }
func (r *migrationRows) Next(dest []driver.Value) error {
	if r.next >= len(r.values) {
		return io.EOF
	}
	copy(dest, r.values[r.next])
	r.next++
	return nil
}

func newMigrationRows(columns []string, values ...[]driver.Value) *migrationRows {
	return &migrationRows{columns: columns, values: values}
}

func migrationTableRows() driver.Rows {
	rows := newMigrationRows([]string{"table_name", "engine", "table_collation"})
	for _, table := range migrationTableNames() {
		rows.values = append(rows.values, []driver.Value{table, "InnoDB", "utf8mb4_0900_ai_ci"})
	}
	return rows
}

func migrationColumnRows() driver.Rows {
	rows := newMigrationRows([]string{"table_name", "column_name", "column_type", "is_nullable", "column_default", "extra"})
	for _, table := range migrationTableNames() {
		ddl := migrationDDL(table)
		for _, line := range ddlBodyLines(ddl) {
			if strings.HasPrefix(line, "PRIMARY KEY ") || strings.HasPrefix(line, "KEY ") {
				continue
			}
			line = strings.TrimSuffix(line, ",")
			fields := strings.Fields(line)
			nullIndex := -1
			for index := 1; index < len(fields); index++ {
				if fields[index] == "NULL" || fields[index] == "NOT" {
					nullIndex = index
					break
				}
			}
			if nullIndex < 0 {
				panic("test DDL column has no nullability: " + line)
			}
			nullable := "NO"
			if fields[nullIndex] == "NULL" {
				nullable = "YES"
			}
			var defaultValue driver.Value
			for index := nullIndex + 1; index+1 < len(fields); index++ {
				if fields[index] == "DEFAULT" {
					defaultValue = fields[index+1]
					break
				}
			}
			rows.values = append(rows.values, []driver.Value{table, fields[0], strings.ToLower(strings.Join(fields[1:nullIndex], " ")), nullable, defaultValue, ""})
		}
	}
	return rows
}

func migrationIndexRows() driver.Rows {
	rows := newMigrationRows([]string{"table_name", "index_name", "non_unique", "seq_in_index", "column_name", "collation"})
	for _, table := range migrationTableNames() {
		for _, line := range ddlBodyLines(migrationDDL(table)) {
			line = strings.TrimSuffix(line, ",")
			name := ""
			nonUnique := int64(1)
			switch {
			case strings.HasPrefix(line, "PRIMARY KEY "):
				name = "PRIMARY"
				nonUnique = 0
			case strings.HasPrefix(line, "KEY "):
				name = strings.Fields(line)[1]
			default:
				continue
			}
			open := strings.IndexByte(line, '(')
			close := strings.LastIndexByte(line, ')')
			for index, rawColumn := range strings.Split(line[open+1:close], ",") {
				column := strings.TrimSpace(rawColumn)
				collation := "A"
				if strings.HasSuffix(column, " DESC") {
					column = strings.TrimSuffix(column, " DESC")
					collation = "D"
				}
				rows.values = append(rows.values, []driver.Value{table, name, nonUnique, int64(index + 1), column, collation})
			}
		}
	}
	return rows
}

func migrationTableNames() []string {
	return append([]string{"schema_version"}, mysql.ExpectedTables()...)
}

func migrationDDL(table string) string {
	switch {
	case table == "schema_version":
		return "CREATE TABLE `schema_version` (\n  version BIGINT UNSIGNED NOT NULL,\n  applied_at DATETIME(3) NOT NULL,\n  PRIMARY KEY (version)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4"
	case strings.HasPrefix(table, "user_book_state_"):
		return mysql.StateTableDDL(table)
	case table == "user_sync_clock":
		return mysql.SyncClockDDL()
	case strings.HasPrefix(table, "outbox_event_"):
		return mysql.OutboxTableDDL(table)
	default:
		panic("unexpected migration table " + table)
	}
}

func ddlBodyLines(ddl string) []string {
	start := strings.Index(ddl, "(\n")
	end := strings.LastIndex(ddl, "\n)")
	if start < 0 || end < start {
		panic("unexpected test DDL: " + ddl)
	}
	raw := strings.Split(ddl[start+2:end], "\n")
	lines := make([]string, len(raw))
	for index := range raw {
		lines[index] = strings.TrimSpace(raw[index])
	}
	return lines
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
