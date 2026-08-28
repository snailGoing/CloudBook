package main

import (
	"context"
	"database/sql"
	"errors"
	"reflect"
	"strings"
	"testing"

	"github.com/snailGoing/CloudBook/internal/config"
	"github.com/snailGoing/CloudBook/internal/observability"
	mysqlstore "github.com/snailGoing/CloudBook/internal/storage/mysql"
)

func TestRunPropagatesMigrationFailureAndClosesPools(t *testing.T) {
	wantErr := errors.New("DDL failed")
	clusters := testClusters()
	closed := 0
	deps := testDependencies(clusters)
	deps.closeClusters = func(map[string]*sql.DB) error {
		closed++
		return nil
	}
	deps.migrateCluster = func(_ context.Context, db *sql.DB) error {
		if db != clusters["0"] {
			t.Fatalf("migrated cluster 1 after cluster 0 failure")
		}
		return wantErr
	}

	err := run(context.Background(), config.Config{}, deps)
	if !errors.Is(err, wantErr) {
		t.Fatalf("run() error = %v, want %v", err, wantErr)
	}
	if got := observability.ProcessErrorCodeOf(err); got != observability.ProcessErrorMigration {
		t.Fatalf("run() error category = %q, want %q", got, observability.ProcessErrorMigration)
	}
	if closed != 1 {
		t.Fatalf("close calls = %d, want 1", closed)
	}
}

func TestRunMigratesClustersSequentiallyAndRequiresExactV7Agreement(t *testing.T) {
	clusters := testClusters()
	var calls []string
	deps := testDependencies(clusters)
	deps.migrateCluster = func(_ context.Context, db *sql.DB) error {
		calls = append(calls, "migrate-"+clusterID(clusters, db))
		return nil
	}
	deps.schemaVersion = func(_ context.Context, db *sql.DB) (uint64, error) {
		calls = append(calls, "version-"+clusterID(clusters, db))
		return mysqlstore.CurrentSchemaVersion, nil
	}

	if err := run(context.Background(), config.Config{}, deps); err != nil {
		t.Fatalf("run() error = %v", err)
	}
	want := []string{"migrate-0", "version-0", "migrate-1", "version-1"}
	if !reflect.DeepEqual(calls, want) {
		t.Fatalf("calls = %v, want %v", calls, want)
	}
}

func TestRunReturnsSchemaMismatchAndStillClosesPools(t *testing.T) {
	clusters := testClusters()
	closed := 0
	deps := testDependencies(clusters)
	deps.closeClusters = func(map[string]*sql.DB) error {
		closed++
		return nil
	}
	deps.schemaVersion = func(_ context.Context, db *sql.DB) (uint64, error) {
		if db == clusters["0"] {
			return mysqlstore.CurrentSchemaVersion, nil
		}
		return mysqlstore.CurrentSchemaVersion - 1, nil
	}

	err := run(context.Background(), config.Config{}, deps)
	if err == nil || !strings.Contains(err.Error(), "schema version mismatch") {
		t.Fatalf("run() error = %v, want schema mismatch", err)
	}
	if got := observability.ProcessErrorCodeOf(err); got != observability.ProcessErrorMigration {
		t.Fatalf("run() error category = %q, want %q", got, observability.ProcessErrorMigration)
	}
	if closed != 1 {
		t.Fatalf("close calls = %d, want 1", closed)
	}
}

func testClusters() map[string]*sql.DB {
	return map[string]*sql.DB{"0": {}, "1": {}}
}

func testDependencies(clusters map[string]*sql.DB) dependencies {
	return dependencies{
		openClusters:  func(context.Context, config.Config) (map[string]*sql.DB, error) { return clusters, nil },
		closeClusters: func(map[string]*sql.DB) error { return nil },
		migrateCluster: func(context.Context, *sql.DB) error {
			return nil
		},
		schemaVersion: func(context.Context, *sql.DB) (uint64, error) {
			return mysqlstore.CurrentSchemaVersion, nil
		},
	}
}

func clusterID(clusters map[string]*sql.DB, db *sql.DB) string {
	for id, candidate := range clusters {
		if candidate == db {
			return id
		}
	}
	return "unknown"
}
