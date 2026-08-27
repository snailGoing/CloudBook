package mysql

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
	"time"

	mysqldriver "github.com/go-sql-driver/mysql"
	"github.com/snailGoing/CloudBook/internal/config"
)

var clusterIDs = []string{"0", "1"}

// OpenClusters opens and verifies one writer pool for each configured MySQL
// cluster. If either cluster cannot be reached, every pool opened so far is
// closed before the error is returned.
func OpenClusters(ctx context.Context, cfg config.Config) (map[string]*sql.DB, error) {
	clusters := make(map[string]*sql.DB, len(clusterIDs))
	for _, clusterID := range clusterIDs {
		dsn := strings.TrimSpace(cfg.ClusterDSNs[clusterID])
		if dsn == "" {
			closeClusters(clusters)
			return nil, fmt.Errorf("open cluster %s: missing DSN", clusterID)
		}
		normalizedDSN, err := normalizeDSN(dsn)
		if err != nil {
			closeClusters(clusters)
			return nil, fmt.Errorf("open cluster %s: parse DSN: %w", clusterID, err)
		}
		db, err := sql.Open("mysql", normalizedDSN)
		if err != nil {
			closeClusters(clusters)
			return nil, fmt.Errorf("open cluster %s: %w", clusterID, err)
		}
		db.SetMaxOpenConns(cfg.MySQLMaxOpenConns)
		db.SetMaxIdleConns(cfg.MySQLMaxIdleConns)
		db.SetConnMaxLifetime(cfg.MySQLConnMaxLifetime)
		db.SetConnMaxIdleTime(cfg.MySQLConnMaxIdleTime)
		if err := db.PingContext(ctx); err != nil {
			_ = db.Close()
			closeClusters(clusters)
			return nil, fmt.Errorf("ping cluster %s: %w", clusterID, err)
		}
		clusters[clusterID] = db
	}
	return clusters, nil
}

func normalizeDSN(dsn string) (string, error) {
	config, err := mysqldriver.ParseDSN(dsn)
	if err != nil {
		return "", err
	}
	config.ParseTime = true
	config.Loc = time.UTC
	if config.Params == nil {
		config.Params = make(map[string]string)
	}
	config.Params["time_zone"] = "'+00:00'"
	return config.FormatDSN(), nil
}

// CloseClusters closes every pool returned by OpenClusters and returns the
// first close failure, if any.
func CloseClusters(clusters map[string]*sql.DB) error {
	return closeClusters(clusters)
}

func closeClusters(clusters map[string]*sql.DB) error {
	var firstErr error
	for _, clusterID := range clusterIDs {
		db := clusters[clusterID]
		if db == nil {
			continue
		}
		if err := db.Close(); err != nil && firstErr == nil {
			firstErr = fmt.Errorf("close cluster %s: %w", clusterID, err)
		}
	}
	return firstErr
}
