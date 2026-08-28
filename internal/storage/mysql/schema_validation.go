package mysql

import (
	"context"
	"database/sql"
	"fmt"
	"sort"
	"strings"
)

type columnContract struct {
	name         string
	typeName     string
	nullable     bool
	defaultValue *string
}

type indexColumnContract struct {
	name       string
	descending bool
}

type indexContract struct {
	unique  bool
	columns []indexColumnContract
}

type tableContract struct {
	columns []columnContract
	indexes map[string]indexContract
}

type actualColumn struct {
	name         string
	typeName     string
	nullable     bool
	defaultValue sql.NullString
	extra        string
}

type actualIndex struct {
	unique  bool
	columns []indexColumnContract
}

// ValidateSchema verifies the complete v7 table, column, and index contract.
// It ignores unrelated application tables in the same database.
func ValidateSchema(ctx context.Context, db *sql.DB) error {
	if db == nil {
		return fmt.Errorf("validate schema: nil database")
	}
	contracts := expectedSchemaContracts()
	if err := validateTables(ctx, db, contracts); err != nil {
		return err
	}
	if err := validateColumns(ctx, db, contracts); err != nil {
		return err
	}
	if err := validateIndexes(ctx, db, contracts); err != nil {
		return err
	}
	return nil
}

func ensureOutboxClaimToken(ctx context.Context, db *sql.DB, table string) error {
	var count int
	query := `SELECT COUNT(*) FROM information_schema.columns
		WHERE table_schema=DATABASE() AND table_name=? AND column_name='claim_token'`
	if err := db.QueryRowContext(ctx, query, table).Scan(&count); err != nil {
		return fmt.Errorf("inspect %s claim token: %w", table, err)
	}
	if count == 1 {
		return nil
	}
	if count != 0 {
		return fmt.Errorf("schema drift: %s has %d claim_token columns", table, count)
	}
	if _, err := db.ExecContext(ctx, `ALTER TABLE `+quoteIdentifier(table)+` ADD COLUMN claim_token BINARY(16) NULL AFTER status`); err != nil {
		// A concurrent migration may have added the column after our check.
		if queryErr := db.QueryRowContext(ctx, query, table).Scan(&count); queryErr == nil && count == 1 {
			return nil
		}
		return fmt.Errorf("add %s claim token: %w", table, err)
	}
	return nil
}

func validateTables(ctx context.Context, db *sql.DB, contracts map[string]tableContract) error {
	rows, err := db.QueryContext(ctx, `SELECT table_name, engine, table_collation
		FROM information_schema.tables WHERE table_schema=DATABASE()`)
	if err != nil {
		return fmt.Errorf("inspect schema tables: %w", err)
	}
	defer rows.Close()
	found := make(map[string]bool, len(contracts))
	for rows.Next() {
		var table string
		var engine, collation sql.NullString
		if err := rows.Scan(&table, &engine, &collation); err != nil {
			return fmt.Errorf("inspect schema table row: %w", err)
		}
		if _, expected := contracts[table]; !expected {
			continue
		}
		found[table] = true
		if !engine.Valid || !strings.EqualFold(engine.String, "InnoDB") {
			return fmt.Errorf("schema drift: %s engine %q, want InnoDB", table, engine.String)
		}
		if !collation.Valid || !strings.HasPrefix(strings.ToLower(collation.String), "utf8mb4_") {
			return fmt.Errorf("schema drift: %s collation %q, want utf8mb4", table, collation.String)
		}
	}
	if err := rows.Err(); err != nil {
		return fmt.Errorf("inspect schema tables: %w", err)
	}
	for _, table := range sortedContractTables(contracts) {
		if !found[table] {
			return fmt.Errorf("schema drift: missing table %s", table)
		}
	}
	return nil
}

func validateColumns(ctx context.Context, db *sql.DB, contracts map[string]tableContract) error {
	rows, err := db.QueryContext(ctx, `SELECT table_name, column_name, column_type, is_nullable, column_default, extra
		FROM information_schema.columns WHERE table_schema=DATABASE()
		ORDER BY table_name, ordinal_position`)
	if err != nil {
		return fmt.Errorf("inspect schema columns: %w", err)
	}
	defer rows.Close()
	actual := make(map[string][]actualColumn, len(contracts))
	for rows.Next() {
		var table, nullable string
		var column actualColumn
		if err := rows.Scan(&table, &column.name, &column.typeName, &nullable, &column.defaultValue, &column.extra); err != nil {
			return fmt.Errorf("inspect schema column row: %w", err)
		}
		if _, expected := contracts[table]; expected {
			column.nullable = nullable == "YES"
			actual[table] = append(actual[table], column)
		}
	}
	if err := rows.Err(); err != nil {
		return fmt.Errorf("inspect schema columns: %w", err)
	}
	for _, table := range sortedContractTables(contracts) {
		want := contracts[table].columns
		got := actual[table]
		if len(got) != len(want) {
			return fmt.Errorf("schema drift: %s has %d columns, want %d", table, len(got), len(want))
		}
		for index := range want {
			if err := compareColumn(table, got[index], want[index]); err != nil {
				return err
			}
		}
	}
	return nil
}

func compareColumn(table string, got actualColumn, want columnContract) error {
	prefix := "schema drift: " + table + "." + want.name
	if got.name != want.name {
		return fmt.Errorf("schema drift: %s column %d is %q, want %q", table, 1, got.name, want.name)
	}
	if !strings.EqualFold(got.typeName, want.typeName) {
		return fmt.Errorf("%s type %q, want %q", prefix, got.typeName, want.typeName)
	}
	if got.nullable != want.nullable {
		return fmt.Errorf("%s nullable=%t, want %t", prefix, got.nullable, want.nullable)
	}
	if want.defaultValue == nil && got.defaultValue.Valid {
		return fmt.Errorf("%s default %q, want NULL", prefix, got.defaultValue.String)
	}
	if want.defaultValue != nil && (!got.defaultValue.Valid || got.defaultValue.String != *want.defaultValue) {
		return fmt.Errorf("%s default %q, want %q", prefix, got.defaultValue.String, *want.defaultValue)
	}
	if got.extra != "" {
		return fmt.Errorf("%s extra %q, want empty", prefix, got.extra)
	}
	return nil
}

func validateIndexes(ctx context.Context, db *sql.DB, contracts map[string]tableContract) error {
	rows, err := db.QueryContext(ctx, `SELECT table_name, index_name, non_unique, seq_in_index, column_name, collation
		FROM information_schema.statistics WHERE table_schema=DATABASE()
		ORDER BY table_name, index_name, seq_in_index`)
	if err != nil {
		return fmt.Errorf("inspect schema indexes: %w", err)
	}
	defer rows.Close()
	actual := make(map[string]map[string]actualIndex, len(contracts))
	for rows.Next() {
		var table, name, column string
		var nonUnique, sequence int
		var collation sql.NullString
		if err := rows.Scan(&table, &name, &nonUnique, &sequence, &column, &collation); err != nil {
			return fmt.Errorf("inspect schema index row: %w", err)
		}
		if _, expected := contracts[table]; !expected {
			continue
		}
		if actual[table] == nil {
			actual[table] = make(map[string]actualIndex)
		}
		index := actual[table][name]
		if sequence != len(index.columns)+1 {
			return fmt.Errorf("schema drift: %s index %s has sequence %d", table, name, sequence)
		}
		if len(index.columns) > 0 && index.unique != (nonUnique == 0) {
			return fmt.Errorf("schema drift: %s index %s uniqueness changes between columns", table, name)
		}
		index.unique = nonUnique == 0
		index.columns = append(index.columns, indexColumnContract{name: column, descending: collation.Valid && collation.String == "D"})
		actual[table][name] = index
	}
	if err := rows.Err(); err != nil {
		return fmt.Errorf("inspect schema indexes: %w", err)
	}
	for _, table := range sortedContractTables(contracts) {
		want := contracts[table].indexes
		got := actual[table]
		if len(got) != len(want) {
			return fmt.Errorf("schema drift: %s has %d indexes, want %d", table, len(got), len(want))
		}
		for name, wantIndex := range want {
			gotIndex, exists := got[name]
			if !exists {
				return fmt.Errorf("schema drift: %s missing index %s", table, name)
			}
			if gotIndex.unique != wantIndex.unique || !equalIndexColumns(gotIndex.columns, wantIndex.columns) {
				return fmt.Errorf("schema drift: %s index %s does not match v7", table, name)
			}
		}
	}
	return nil
}

func equalIndexColumns(left, right []indexColumnContract) bool {
	if len(left) != len(right) {
		return false
	}
	for index := range left {
		if left[index] != right[index] {
			return false
		}
	}
	return true
}

func expectedSchemaContracts() map[string]tableContract {
	contracts := make(map[string]tableContract, 134)
	contracts["schema_version"] = tableContract{
		columns: []columnContract{
			{name: "version", typeName: "bigint unsigned"},
			{name: "applied_at", typeName: "datetime(3)"},
		},
		indexes: primaryIndex("version"),
	}
	state := tableContract{
		columns: []columnContract{
			{name: "slot_id", typeName: "smallint unsigned"},
			{name: "user_id", typeName: "bigint unsigned"},
			{name: "book_id", typeName: "bigint unsigned"},
			{name: "book_name", typeName: "varchar(255)"},
			{name: "author", typeName: "varchar(255)"},
			{name: "cover_uri", typeName: "varchar(512)", nullable: true},
			{name: "shelf_status", typeName: "tinyint unsigned"},
			{name: "added_at", typeName: "datetime(3)", nullable: true},
			{name: "removed_at", typeName: "datetime(3)", nullable: true},
			{name: "last_read_at", typeName: "datetime(3)", nullable: true},
			{name: "chapter_id", typeName: "bigint unsigned", nullable: true},
			{name: "chapter_order", typeName: "int unsigned", nullable: true},
			{name: "content_version", typeName: "bigint unsigned", nullable: true},
			{name: "anchor_id", typeName: "varchar(64)", nullable: true},
			{name: "anchor_offset", typeName: "int unsigned", nullable: true},
			{name: "percent_bp", typeName: "smallint unsigned"},
			{name: "last_op_type", typeName: "tinyint unsigned"},
			{name: "last_changed_at_ms", typeName: "bigint unsigned"},
			{name: "last_device_id", typeName: "binary(16)"},
			{name: "last_change_ver", typeName: "bigint unsigned"},
			{name: "updated_at", typeName: "datetime(3)"},
		},
		indexes: map[string]indexContract{
			"PRIMARY":        {unique: true, columns: indexColumns("slot_id", "user_id", "book_id")},
			"idx_user_list":  {columns: []indexColumnContract{{name: "slot_id"}, {name: "user_id"}, {name: "shelf_status"}, {name: "last_changed_at_ms", descending: true}}},
			"idx_user_delta": {columns: indexColumns("slot_id", "user_id", "last_change_ver")},
		},
	}
	for tableID := 0; tableID < 128; tableID++ {
		contracts[fmt.Sprintf("user_book_state_%03d", tableID)] = state
	}
	zero := "0"
	contracts["user_sync_clock"] = tableContract{
		columns: []columnContract{
			{name: "slot_id", typeName: "smallint unsigned"},
			{name: "user_id", typeName: "bigint unsigned"},
			{name: "current_cache_ver", typeName: "bigint unsigned", defaultValue: &zero},
			{name: "min_retained_cache_ver", typeName: "bigint unsigned", defaultValue: &zero},
			{name: "updated_at", typeName: "datetime(3)"},
		},
		indexes: primaryIndex("slot_id", "user_id"),
	}
	outbox := tableContract{
		columns: []columnContract{
			{name: "event_id", typeName: "binary(16)"},
			{name: "slot_id", typeName: "smallint unsigned"},
			{name: "user_id", typeName: "bigint unsigned"},
			{name: "cache_ver", typeName: "bigint unsigned"},
			{name: "trace_id", typeName: "binary(16)"},
			{name: "source_device_id", typeName: "binary(16)"},
			{name: "payload", typeName: "json"},
			{name: "status", typeName: "tinyint unsigned"},
			{name: "claim_token", typeName: "binary(16)", nullable: true},
			{name: "retry_count", typeName: "smallint unsigned"},
			{name: "available_at", typeName: "datetime(3)"},
			{name: "last_error_code", typeName: "varchar(64)", nullable: true},
			{name: "created_at", typeName: "datetime(3)"},
			{name: "published_at", typeName: "datetime(3)", nullable: true},
		},
		indexes: map[string]indexContract{
			"PRIMARY":             {unique: true, columns: indexColumns("event_id")},
			"idx_outbox_relay":    {columns: indexColumns("status", "available_at", "event_id")},
			"idx_outbox_user_ver": {columns: indexColumns("slot_id", "user_id", "cache_ver")},
		},
	}
	for tableID := 0; tableID < 4; tableID++ {
		contracts[fmt.Sprintf("outbox_event_%02d", tableID)] = outbox
	}
	return contracts
}

func primaryIndex(columns ...string) map[string]indexContract {
	return map[string]indexContract{"PRIMARY": {unique: true, columns: indexColumns(columns...)}}
}

func indexColumns(columns ...string) []indexColumnContract {
	result := make([]indexColumnContract, len(columns))
	for index, column := range columns {
		result[index] = indexColumnContract{name: column}
	}
	return result
}

func sortedContractTables(contracts map[string]tableContract) []string {
	tables := make([]string, 0, len(contracts))
	for table := range contracts {
		tables = append(tables, table)
	}
	sort.Strings(tables)
	return tables
}
