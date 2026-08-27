// Command bookshelf-migrate applies the v7 schema to both MySQL clusters.
package main

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log"
	"os"
	"os/signal"
	"syscall"

	"github.com/snailGoing/CloudBook/internal/config"
	mysqlstore "github.com/snailGoing/CloudBook/internal/storage/mysql"
)

type dependencies struct {
	openClusters   func(context.Context, config.Config) (map[string]*sql.DB, error)
	closeClusters  func(map[string]*sql.DB) error
	migrateCluster func(context.Context, *sql.DB) error
	schemaVersion  func(context.Context, *sql.DB) (uint64, error)
}

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	err := execute(ctx)
	stop()
	if err != nil {
		log.Printf("bookshelf migration failed: %v", err)
		os.Exit(1)
	}
	fmt.Printf("migrated clusters 0 and 1 to schema version %d\n", mysqlstore.CurrentSchemaVersion)
}

func execute(ctx context.Context) error {
	cfg, err := config.LoadMigration()
	if err != nil {
		return err
	}
	return run(ctx, cfg, productionDependencies())
}

func productionDependencies() dependencies {
	return dependencies{
		openClusters:   mysqlstore.OpenClusters,
		closeClusters:  mysqlstore.CloseClusters,
		migrateCluster: mysqlstore.MigrateCluster,
		schemaVersion:  mysqlstore.SchemaVersion,
	}
}

func run(ctx context.Context, cfg config.Config, deps dependencies) (resultErr error) {
	clusters, err := deps.openClusters(ctx, cfg)
	if err != nil {
		return fmt.Errorf("open MySQL writers: %w", err)
	}
	defer func() {
		if err := deps.closeClusters(clusters); err != nil {
			resultErr = errors.Join(resultErr, fmt.Errorf("close MySQL writers: %w", err))
		}
	}()

	versions := make(map[string]uint64, 2)
	for _, clusterID := range []string{"0", "1"} {
		db := clusters[clusterID]
		if err := deps.migrateCluster(ctx, db); err != nil {
			return fmt.Errorf("migrate cluster %s: %w", clusterID, err)
		}
		version, err := deps.schemaVersion(ctx, db)
		if err != nil {
			return fmt.Errorf("read schema version for cluster %s: %w", clusterID, err)
		}
		versions[clusterID] = version
	}
	if versions["0"] != versions["1"] {
		return fmt.Errorf("schema version mismatch: cluster 0=%d cluster 1=%d", versions["0"], versions["1"])
	}
	if versions["0"] != mysqlstore.CurrentSchemaVersion {
		return fmt.Errorf("schema version %d is not supported (want %d)", versions["0"], mysqlstore.CurrentSchemaVersion)
	}
	return nil
}
