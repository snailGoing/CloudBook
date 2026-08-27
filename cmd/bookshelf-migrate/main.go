// Command bookshelf-migrate applies the v7 schema to both MySQL clusters.
package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"os/signal"
	"syscall"

	"github.com/snailGoing/CloudBook/internal/config"
	mysqlstore "github.com/snailGoing/CloudBook/internal/storage/mysql"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	cfg, err := config.Load()
	if err != nil {
		log.Fatal(err)
	}
	clusters, err := mysqlstore.OpenClusters(ctx, cfg)
	if err != nil {
		log.Fatal(err)
	}
	defer func() {
		if err := mysqlstore.CloseClusters(clusters); err != nil {
			log.Printf("close database pools: %v", err)
		}
	}()

	versions := make(map[string]uint64, 2)
	for _, clusterID := range []string{"0", "1"} {
		db := clusters[clusterID]
		if err := mysqlstore.MigrateCluster(ctx, db); err != nil {
			log.Fatalf("migrate cluster %s: %v", clusterID, err)
		}
		version, err := mysqlstore.SchemaVersion(ctx, db)
		if err != nil {
			log.Fatalf("read schema version for cluster %s: %v", clusterID, err)
		}
		versions[clusterID] = version
	}
	if versions["0"] != versions["1"] {
		log.Fatalf("schema version mismatch: cluster 0=%d cluster 1=%d", versions["0"], versions["1"])
	}
	if versions["0"] != mysqlstore.CurrentSchemaVersion {
		log.Fatalf("schema version %d is not supported (want %d)", versions["0"], mysqlstore.CurrentSchemaVersion)
	}
	fmt.Printf("migrated clusters 0 and 1 to schema version %d\n", versions["0"])
}
