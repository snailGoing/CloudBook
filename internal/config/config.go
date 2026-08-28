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
	Environment                 string
	TrustedHeaders              bool
	DemoUIEnabled               bool
	HTTPAddr                    string
	ClusterDSNs                 map[string]string
	SlotMap                     [256]string
	MySQLMaxOpenConns           int
	MySQLMaxIdleConns           int
	MySQLConnMaxLifetime        time.Duration
	MySQLConnMaxIdleTime        time.Duration
	RedisAddr                   string
	RedisUsername               string
	RedisPassword               string
	RedisDB                     int
	KafkaBrokers                []string
	KafkaPublishTimeout         time.Duration
	KafkaTopicPartitions        int
	KafkaTopicRetention         time.Duration
	KafkaTopicReplicationFactor int
	RelayHTTPAddr               string
	RelayLeaseDuration          time.Duration
	RelayPollInterval           time.Duration
	RelayBatchSize              int
	RelayMaxRetries             uint16
	RelayInitialBackoff         time.Duration
	RelayMaxBackoff             time.Duration
	ShutdownTimeout             time.Duration
}

// Load reads every shared setting and requires all service endpoints. It is
// useful for validation tests; commands use their process-specific loaders.
func Load() (Config, error) {
	cfg, err := loadCommon()
	if err != nil {
		return Config{}, err
	}
	if cfg, err = loadAPI(cfg); err != nil {
		return Config{}, err
	}
	return loadRelay(cfg)
}

// LoadAPI loads API settings without making Kafka an API dependency.
func LoadAPI() (Config, error) {
	cfg, err := loadCommon()
	if err != nil {
		return Config{}, err
	}
	return loadAPI(cfg)
}

// LoadRelay loads Relay settings without making Redis a Relay dependency.
func LoadRelay() (Config, error) {
	cfg, err := loadCommon()
	if err != nil {
		return Config{}, err
	}
	return loadRelay(cfg)
}

// LoadMigration loads only settings required to migrate the MySQL clusters.
func LoadMigration() (Config, error) {
	return loadCommon()
}

func loadCommon() (Config, error) {
	cfg := Config{
		Environment:          valueOrDefault("ENV", "development"),
		ClusterDSNs:          map[string]string{cluster0: os.Getenv("MYSQL_CLUSTER_0_DSN"), cluster1: os.Getenv("MYSQL_CLUSTER_1_DSN")},
		MySQLMaxOpenConns:    40,
		MySQLMaxIdleConns:    20,
		MySQLConnMaxLifetime: 30 * time.Minute,
		MySQLConnMaxIdleTime: 5 * time.Minute,
		ShutdownTimeout:      20 * time.Second,
	}

	if cfg.Environment != "test" {
		for _, clusterID := range []string{cluster0, cluster1} {
			if strings.TrimSpace(cfg.ClusterDSNs[clusterID]) == "" {
				return Config{}, fmt.Errorf("MYSQL_CLUSTER_%s_DSN is required outside test mode", clusterID)
			}
		}
	}

	var err error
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

func loadAPI(cfg Config) (Config, error) {
	cfg.HTTPAddr = valueOrDefault("HTTP_ADDR", ":8080")
	cfg.RedisAddr = strings.TrimSpace(os.Getenv("REDIS_ADDR"))
	cfg.RedisUsername = strings.TrimSpace(os.Getenv("REDIS_USERNAME"))
	cfg.RedisPassword = os.Getenv("REDIS_PASSWORD")

	var err error
	if cfg.TrustedHeaders, err = boolValue("DEV_TRUSTED_HEADERS", false); err != nil {
		return Config{}, err
	}
	if cfg.DemoUIEnabled, err = boolValue("DEMO_UI_ENABLED", false); err != nil {
		return Config{}, err
	}
	if cfg.TrustedHeaders && cfg.Environment != "development" && cfg.Environment != "test" {
		return Config{}, fmt.Errorf("DEV_TRUSTED_HEADERS can only be enabled in development or test mode")
	}
	if cfg.Environment != "test" && cfg.RedisAddr == "" {
		return Config{}, fmt.Errorf("REDIS_ADDR is required outside test mode")
	}
	if cfg.SlotMap, err = slotMapValue(os.Getenv("SLOT_MAP")); err != nil {
		return Config{}, err
	}
	if cfg.RedisDB, err = nonNegativeIntValue("REDIS_DB", 0); err != nil {
		return Config{}, err
	}
	return cfg, nil
}

func loadRelay(cfg Config) (Config, error) {
	cfg.RelayHTTPAddr = valueOrDefault("RELAY_HTTP_ADDR", ":8081")
	cfg.KafkaPublishTimeout = 5 * time.Second
	cfg.KafkaTopicPartitions = 8
	cfg.KafkaTopicRetention = 7 * 24 * time.Hour
	cfg.KafkaTopicReplicationFactor = 1
	if cfg.Environment == "production" {
		cfg.KafkaTopicReplicationFactor = 3
	}
	cfg.RelayLeaseDuration = 30 * time.Second
	cfg.RelayPollInterval = time.Second
	cfg.RelayBatchSize = 100
	cfg.RelayMaxRetries = 5
	cfg.RelayInitialBackoff = time.Second
	cfg.RelayMaxBackoff = time.Minute

	var err error
	if cfg.KafkaBrokers, err = commaSeparatedValue("KAFKA_BROKERS", os.Getenv("KAFKA_BROKERS")); err != nil {
		return Config{}, err
	}
	if cfg.Environment != "test" && len(cfg.KafkaBrokers) == 0 {
		return Config{}, fmt.Errorf("KAFKA_BROKERS is required outside test mode")
	}
	if cfg.KafkaPublishTimeout, err = positiveDurationValue("KAFKA_PUBLISH_TIMEOUT", cfg.KafkaPublishTimeout); err != nil {
		return Config{}, err
	}
	if cfg.KafkaTopicPartitions, err = positiveIntValue("KAFKA_TOPIC_PARTITIONS", cfg.KafkaTopicPartitions); err != nil {
		return Config{}, err
	}
	if cfg.KafkaTopicRetention, err = positiveDurationValue("KAFKA_TOPIC_RETENTION", cfg.KafkaTopicRetention); err != nil {
		return Config{}, err
	}
	if cfg.KafkaTopicReplicationFactor, err = positiveIntValue("KAFKA_TOPIC_REPLICATION_FACTOR", cfg.KafkaTopicReplicationFactor); err != nil {
		return Config{}, err
	}
	if cfg.KafkaTopicPartitions > int(^uint32(0)>>1) {
		return Config{}, fmt.Errorf("KAFKA_TOPIC_PARTITIONS exceeds int32")
	}
	if cfg.KafkaTopicReplicationFactor > int(^uint16(0)>>1) {
		return Config{}, fmt.Errorf("KAFKA_TOPIC_REPLICATION_FACTOR exceeds int16")
	}
	if cfg.RelayLeaseDuration, err = positiveDurationValue("RELAY_LEASE_DURATION", cfg.RelayLeaseDuration); err != nil {
		return Config{}, err
	}
	if cfg.RelayPollInterval, err = positiveDurationValue("RELAY_POLL_INTERVAL", cfg.RelayPollInterval); err != nil {
		return Config{}, err
	}
	if cfg.RelayBatchSize, err = positiveIntValue("RELAY_BATCH_SIZE", cfg.RelayBatchSize); err != nil {
		return Config{}, err
	}
	if cfg.RelayMaxRetries, err = positiveUint16Value("RELAY_MAX_RETRIES", cfg.RelayMaxRetries); err != nil {
		return Config{}, err
	}
	if cfg.RelayInitialBackoff, err = positiveDurationValue("RELAY_INITIAL_BACKOFF", cfg.RelayInitialBackoff); err != nil {
		return Config{}, err
	}
	if cfg.RelayMaxBackoff, err = positiveDurationValue("RELAY_MAX_BACKOFF", cfg.RelayMaxBackoff); err != nil {
		return Config{}, err
	}
	if cfg.RelayMaxBackoff < cfg.RelayInitialBackoff {
		return Config{}, fmt.Errorf("RELAY_MAX_BACKOFF must not be shorter than RELAY_INITIAL_BACKOFF")
	}
	if cfg.KafkaPublishTimeout > (time.Duration(1<<63-1)/2) || cfg.RelayLeaseDuration <= 2*cfg.KafkaPublishTimeout {
		return Config{}, fmt.Errorf("RELAY_LEASE_DURATION must exceed two topic publish timeouts")
	}
	return cfg, nil
}

func commaSeparatedValue(name, value string) ([]string, error) {
	value = strings.TrimSpace(value)
	if value == "" {
		return nil, nil
	}
	parts := strings.Split(value, ",")
	for index := range parts {
		parts[index] = strings.TrimSpace(parts[index])
		if parts[index] == "" {
			return nil, fmt.Errorf("%s must contain only non-empty values", name)
		}
	}
	return parts, nil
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

func nonNegativeIntValue(name string, fallback int) (int, error) {
	value := strings.TrimSpace(os.Getenv(name))
	if value == "" {
		return fallback, nil
	}
	parsed, err := strconv.Atoi(value)
	if err != nil || parsed < 0 {
		return 0, fmt.Errorf("%s must be a non-negative integer", name)
	}
	return parsed, nil
}

func positiveUint16Value(name string, fallback uint16) (uint16, error) {
	value := strings.TrimSpace(os.Getenv(name))
	if value == "" {
		return fallback, nil
	}
	parsed, err := strconv.ParseUint(value, 10, 16)
	if err != nil || parsed == 0 {
		return 0, fmt.Errorf("%s must be a positive uint16", name)
	}
	return uint16(parsed), nil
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
