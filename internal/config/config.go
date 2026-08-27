// Package config loads and validates process configuration from the environment.
package config

import (
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"
)

const (
	cluster0 = "0"
	cluster1 = "1"
)

// Config contains the shared process settings required to connect to both
// bookshelf MySQL clusters and route user slots between them.
type Config struct {
	Environment          string
	TrustedHeaders       bool
	ClusterDSNs          map[string]string
	SlotMap              [256]string
	MySQLMaxOpenConns    int
	MySQLMaxIdleConns    int
	MySQLConnMaxLifetime time.Duration
	MySQLConnMaxIdleTime time.Duration
	ShutdownTimeout      time.Duration
}

// Load reads environment variables and rejects unsafe or incomplete startup
// configuration. ENV=test is the only mode that may omit MySQL DSNs.
func Load() (Config, error) {
	cfg := Config{
		Environment:          valueOrDefault("ENV", "development"),
		ClusterDSNs:          map[string]string{cluster0: os.Getenv("MYSQL_CLUSTER_0_DSN"), cluster1: os.Getenv("MYSQL_CLUSTER_1_DSN")},
		MySQLMaxOpenConns:    40,
		MySQLMaxIdleConns:    20,
		MySQLConnMaxLifetime: 30 * time.Minute,
		MySQLConnMaxIdleTime: 5 * time.Minute,
		ShutdownTimeout:      20 * time.Second,
	}

	var err error
	if cfg.TrustedHeaders, err = boolValue("DEV_TRUSTED_HEADERS", false); err != nil {
		return Config{}, err
	}
	if cfg.TrustedHeaders && cfg.Environment != "development" && cfg.Environment != "test" {
		return Config{}, fmt.Errorf("DEV_TRUSTED_HEADERS can only be enabled in development or test mode")
	}
	if cfg.Environment != "test" {
		for _, clusterID := range []string{cluster0, cluster1} {
			if strings.TrimSpace(cfg.ClusterDSNs[clusterID]) == "" {
				return Config{}, fmt.Errorf("MYSQL_CLUSTER_%s_DSN is required outside test mode", clusterID)
			}
		}
	}
	if cfg.SlotMap, err = slotMapValue(os.Getenv("SLOT_MAP")); err != nil {
		return Config{}, err
	}
	if cfg.MySQLMaxOpenConns, err = positiveIntValue("MYSQL_MAX_OPEN_CONNS", cfg.MySQLMaxOpenConns); err != nil {
		return Config{}, err
	}
	if cfg.MySQLMaxIdleConns, err = positiveIntValue("MYSQL_MAX_IDLE_CONNS", cfg.MySQLMaxIdleConns); err != nil {
		return Config{}, err
	}
	if cfg.MySQLMaxIdleConns > cfg.MySQLMaxOpenConns {
		return Config{}, fmt.Errorf("MYSQL_MAX_IDLE_CONNS must not exceed MYSQL_MAX_OPEN_CONNS")
	}
	if cfg.MySQLConnMaxLifetime, err = positiveDurationValue("MYSQL_CONN_MAX_LIFETIME", cfg.MySQLConnMaxLifetime); err != nil {
		return Config{}, err
	}
	if cfg.MySQLConnMaxIdleTime, err = positiveDurationValue("MYSQL_CONN_MAX_IDLE_TIME", cfg.MySQLConnMaxIdleTime); err != nil {
		return Config{}, err
	}
	if cfg.ShutdownTimeout, err = positiveDurationValue("SHUTDOWN_TIMEOUT", cfg.ShutdownTimeout); err != nil {
		return Config{}, err
	}

	return cfg, nil
}

func valueOrDefault(name, fallback string) string {
	if value := strings.TrimSpace(os.Getenv(name)); value != "" {
		return value
	}
	return fallback
}

func boolValue(name string, fallback bool) (bool, error) {
	value := strings.TrimSpace(os.Getenv(name))
	if value == "" {
		return fallback, nil
	}
	parsed, err := strconv.ParseBool(value)
	if err != nil {
		return false, fmt.Errorf("%s must be a boolean: %w", name, err)
	}
	return parsed, nil
}

func positiveIntValue(name string, fallback int) (int, error) {
	value := strings.TrimSpace(os.Getenv(name))
	if value == "" {
		return fallback, nil
	}
	parsed, err := strconv.Atoi(value)
	if err != nil || parsed <= 0 {
		return 0, fmt.Errorf("%s must be a positive integer", name)
	}
	return parsed, nil
}

func positiveDurationValue(name string, fallback time.Duration) (time.Duration, error) {
	value := strings.TrimSpace(os.Getenv(name))
	if value == "" {
		return fallback, nil
	}
	parsed, err := time.ParseDuration(value)
	if err != nil || parsed <= 0 {
		return 0, fmt.Errorf("%s must be a positive duration", name)
	}
	return parsed, nil
}

func slotMapValue(value string) ([256]string, error) {
	if strings.TrimSpace(value) == "" {
		return defaultSlotMap(), nil
	}

	assignments := strings.Split(value, ",")
	if len(assignments) != 256 {
		return [256]string{}, fmt.Errorf("SLOT_MAP must contain exactly 256 assignments")
	}

	var slots [256]string
	for slotID, clusterID := range assignments {
		clusterID = strings.TrimSpace(clusterID)
		if clusterID != cluster0 && clusterID != cluster1 {
			return [256]string{}, fmt.Errorf("SLOT_MAP assignment %d references unknown cluster %q", slotID, clusterID)
		}
		slots[slotID] = clusterID
	}
	return slots, nil
}

func defaultSlotMap() [256]string {
	var slots [256]string
	for slotID := range slots {
		slots[slotID] = strconv.Itoa(slotID & 1)
	}
	return slots
}
