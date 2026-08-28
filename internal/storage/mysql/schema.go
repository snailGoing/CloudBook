// Package mysql owns the durable MySQL storage contracts for cloud bookshelf.
package mysql

import (
	"context"
	"database/sql"
	"fmt"
)

// CurrentSchemaVersion identifies the v7 storage contract installed by this
// package. It is recorded independently from the 133 core business tables.
const CurrentSchemaVersion uint64 = 7

// ExpectedTables returns every core business table in a deterministic order.
// schema_version is intentionally omitted because it is a migration metadata table.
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

// StateTableDDL returns the v7 DDL for one generated state-table name.
func StateTableDDL(table string) string {
	if !isGeneratedTable(table, "user_book_state", 128, 3) {
		panic(fmt.Sprintf("invalid state table name %q", table))
	}
	return fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %s (
  slot_id SMALLINT UNSIGNED NOT NULL,
  user_id BIGINT UNSIGNED NOT NULL,
  book_id BIGINT UNSIGNED NOT NULL,
  book_name VARCHAR(255) NOT NULL,
  author VARCHAR(255) NOT NULL,
  cover_uri VARCHAR(512) NULL,
  shelf_status TINYINT UNSIGNED NOT NULL,
  added_at DATETIME(3) NULL,
  removed_at DATETIME(3) NULL,
  last_read_at DATETIME(3) NULL,
  chapter_id BIGINT UNSIGNED NULL,
  chapter_order INT UNSIGNED NULL,
  content_version BIGINT UNSIGNED NULL,
  anchor_id VARCHAR(64) NULL,
  anchor_offset INT UNSIGNED NULL,
  percent_bp SMALLINT UNSIGNED NOT NULL,
  last_op_type TINYINT UNSIGNED NOT NULL,
  last_changed_at_ms BIGINT UNSIGNED NOT NULL,
  last_device_id BINARY(16) NOT NULL,
  last_change_ver BIGINT UNSIGNED NOT NULL,
  updated_at DATETIME(3) NOT NULL,
  PRIMARY KEY (slot_id, user_id, book_id),
  KEY idx_user_list (slot_id, user_id, shelf_status, last_changed_at_ms DESC),
  KEY idx_user_delta (slot_id, user_id, last_change_ver)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4`, quoteIdentifier(table))
}

// SyncClockDDL returns the v7 DDL for the account-version table.
func SyncClockDDL() string {
	return `CREATE TABLE IF NOT EXISTS ` + quoteIdentifier("user_sync_clock") + ` (
  slot_id SMALLINT UNSIGNED NOT NULL,
  user_id BIGINT UNSIGNED NOT NULL,
  current_cache_ver BIGINT UNSIGNED NOT NULL DEFAULT 0,
  min_retained_cache_ver BIGINT UNSIGNED NOT NULL DEFAULT 0,
  updated_at DATETIME(3) NOT NULL,
  PRIMARY KEY (slot_id, user_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4`
}

// OutboxTableDDL returns the v7 DDL for one generated Outbox-table name.
func OutboxTableDDL(table string) string {
	if !isGeneratedTable(table, "outbox_event", 4, 2) {
		panic(fmt.Sprintf("invalid Outbox table name %q", table))
	}
	return fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %s (
  event_id BINARY(16) NOT NULL,
  slot_id SMALLINT UNSIGNED NOT NULL,
  user_id BIGINT UNSIGNED NOT NULL,
  cache_ver BIGINT UNSIGNED NOT NULL,
  trace_id BINARY(16) NOT NULL,
  source_device_id BINARY(16) NOT NULL,
  payload JSON NOT NULL,
  status TINYINT UNSIGNED NOT NULL,
  claim_token BINARY(16) NULL,
  retry_count SMALLINT UNSIGNED NOT NULL,
  available_at DATETIME(3) NOT NULL,
  last_error_code VARCHAR(64) NULL,
  created_at DATETIME(3) NOT NULL,
  published_at DATETIME(3) NULL,
  PRIMARY KEY (event_id),
  KEY idx_outbox_relay (status, available_at, event_id),
  KEY idx_outbox_user_ver (slot_id, user_id, cache_ver)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4`, quoteIdentifier(table))
}

func schemaVersionDDL() string {
	return `CREATE TABLE IF NOT EXISTS ` + quoteIdentifier("schema_version") + ` (
  version BIGINT UNSIGNED NOT NULL,
  applied_at DATETIME(3) NOT NULL,
  PRIMARY KEY (version)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4`
}

// MigrateCluster installs every v7 table and records its version. Every
// statement is repeatable, so the command can be safely rerun after failure.
func MigrateCluster(ctx context.Context, db *sql.DB) error {
	if db == nil {
		return fmt.Errorf("migrate cluster: nil database")
	}
	if _, err := db.ExecContext(ctx, schemaVersionDDL()); err != nil {
		return fmt.Errorf("create schema_version: %w", err)
	}
	for _, table := range ExpectedTables() {
		var ddl string
		switch {
		case isGeneratedTable(table, "user_book_state", 128, 3):
			ddl = StateTableDDL(table)
		case table == "user_sync_clock":
			ddl = SyncClockDDL()
		case isGeneratedTable(table, "outbox_event", 4, 2):
			ddl = OutboxTableDDL(table)
		default:
			return fmt.Errorf("no DDL for expected table %q", table)
		}
		if _, err := db.ExecContext(ctx, ddl); err != nil {
			return fmt.Errorf("create %s: %w", table, err)
		}
	}
	for tableID := 0; tableID < 4; tableID++ {
		table := fmt.Sprintf("outbox_event_%02d", tableID)
		if err := ensureOutboxClaimToken(ctx, db, table); err != nil {
			return err
		}
	}
	if err := ValidateSchema(ctx, db); err != nil {
		return err
	}
	if _, err := db.ExecContext(ctx,
		`INSERT IGNORE INTO `+quoteIdentifier("schema_version")+` (version, applied_at) VALUES (?, UTC_TIMESTAMP(3))`,
		CurrentSchemaVersion,
	); err != nil {
		return fmt.Errorf("record schema version: %w", err)
	}
	return nil
}

// SchemaVersion returns the newest migration version recorded on a cluster.
func SchemaVersion(ctx context.Context, db *sql.DB) (uint64, error) {
	if db == nil {
		return 0, fmt.Errorf("read schema version: nil database")
	}
	var version uint64
	if err := db.QueryRowContext(ctx, `SELECT COALESCE(MAX(version), 0) FROM `+quoteIdentifier("schema_version")).Scan(&version); err != nil {
		return 0, fmt.Errorf("read schema version: %w", err)
	}
	return version, nil
}

func quoteIdentifier(name string) string {
	return "`" + name + "`"
}

func isGeneratedTable(table, prefix string, count, width int) bool {
	for i := 0; i < count; i++ {
		if table == fmt.Sprintf("%s_%0*d", prefix, width, i) {
			return true
		}
	}
	return false
}
