package config_test

import (
	"strings"
	"testing"
	"time"

	"github.com/snailGoing/CloudBook/internal/config"
)

func TestLoadUsesDevelopmentDefaultsAndParsesConfiguredValues(t *testing.T) {
	t.Setenv("ENV", "development")
	t.Setenv("MYSQL_CLUSTER_0_DSN", "user:pass@tcp(mysql-0:3306)/bookshelf")
	t.Setenv("MYSQL_CLUSTER_1_DSN", "user:pass@tcp(mysql-1:3306)/bookshelf")
	t.Setenv("SLOT_MAP", alternatingSlots())
	t.Setenv("MYSQL_MAX_OPEN_CONNS", "25")
	t.Setenv("MYSQL_MAX_IDLE_CONNS", "10")
	t.Setenv("MYSQL_CONN_MAX_LIFETIME", "45m")
	t.Setenv("MYSQL_CONN_MAX_IDLE_TIME", "5m")
	t.Setenv("SHUTDOWN_TIMEOUT", "20s")
	t.Setenv("DEV_TRUSTED_HEADERS", "true")
	t.Setenv("DEMO_UI_ENABLED", "true")
	t.Setenv("HTTP_ADDR", ":9090")
	t.Setenv("REDIS_ADDR", "redis:6379")
	t.Setenv("REDIS_USERNAME", "bookshelf")
	t.Setenv("REDIS_PASSWORD", "redis-secret")
	t.Setenv("REDIS_DB", "2")
	t.Setenv("KAFKA_BROKERS", "kafka-0:9092,kafka-1:9092")
	t.Setenv("KAFKA_PUBLISH_TIMEOUT", "6s")
	t.Setenv("KAFKA_TOPIC_PARTITIONS", "12")
	t.Setenv("KAFKA_TOPIC_RETENTION", "72h")
	t.Setenv("KAFKA_TOPIC_REPLICATION_FACTOR", "2")
	t.Setenv("RELAY_HTTP_ADDR", ":9091")
	t.Setenv("RELAY_LEASE_DURATION", "45s")
	t.Setenv("RELAY_POLL_INTERVAL", "2s")
	t.Setenv("RELAY_BATCH_SIZE", "75")
	t.Setenv("RELAY_MAX_RETRIES", "7")
	t.Setenv("RELAY_INITIAL_BACKOFF", "3s")
	t.Setenv("RELAY_MAX_BACKOFF", "2m")

	cfg, err := config.Load()
	if err != nil {
		t.Fatalf("Load() error = %v", err)
	}
	if cfg.Environment != "development" {
		t.Fatalf("Environment = %q, want development", cfg.Environment)
	}
	if !cfg.TrustedHeaders {
		t.Fatal("TrustedHeaders = false, want true")
	}
	if !cfg.DemoUIEnabled {
		t.Fatal("DemoUIEnabled = false, want true")
	}
	if cfg.ClusterDSNs["0"] != "user:pass@tcp(mysql-0:3306)/bookshelf" {
		t.Fatalf("ClusterDSNs[0] = %q", cfg.ClusterDSNs["0"])
	}
	if cfg.ClusterDSNs["1"] != "user:pass@tcp(mysql-1:3306)/bookshelf" {
		t.Fatalf("ClusterDSNs[1] = %q", cfg.ClusterDSNs["1"])
	}
	if cfg.SlotMap[0] != "0" || cfg.SlotMap[1] != "1" || cfg.SlotMap[255] != "1" {
		t.Fatalf("SlotMap was not parsed as alternating cluster IDs: [%q, %q, %q]", cfg.SlotMap[0], cfg.SlotMap[1], cfg.SlotMap[255])
	}
	if cfg.MySQLMaxOpenConns != 25 || cfg.MySQLMaxIdleConns != 10 {
		t.Fatalf("pool sizes = (%d, %d), want (25, 10)", cfg.MySQLMaxOpenConns, cfg.MySQLMaxIdleConns)
	}
	if cfg.MySQLConnMaxLifetime != 45*time.Minute || cfg.MySQLConnMaxIdleTime != 5*time.Minute || cfg.ShutdownTimeout != 20*time.Second {
		t.Fatalf("durations = (%v, %v, %v), want (45m, 5m, 20s)", cfg.MySQLConnMaxLifetime, cfg.MySQLConnMaxIdleTime, cfg.ShutdownTimeout)
	}
	if cfg.HTTPAddr != ":9090" {
		t.Fatalf("HTTPAddr = %q, want :9090", cfg.HTTPAddr)
	}
	if cfg.RedisAddr != "redis:6379" || cfg.RedisUsername != "bookshelf" || cfg.RedisPassword != "redis-secret" || cfg.RedisDB != 2 {
		t.Fatalf("Redis config = (%q, %q, %q, %d)", cfg.RedisAddr, cfg.RedisUsername, cfg.RedisPassword, cfg.RedisDB)
	}
	if strings.Join(cfg.KafkaBrokers, ",") != "kafka-0:9092,kafka-1:9092" {
		t.Fatalf("KafkaBrokers = %v", cfg.KafkaBrokers)
	}
	if cfg.KafkaPublishTimeout != 6*time.Second || cfg.KafkaTopicPartitions != 12 || cfg.KafkaTopicRetention != 72*time.Hour || cfg.KafkaTopicReplicationFactor != 2 || cfg.RelayHTTPAddr != ":9091" {
		t.Fatalf("Kafka/Relay HTTP config = (%v, %d, %v, %d, %q)", cfg.KafkaPublishTimeout, cfg.KafkaTopicPartitions, cfg.KafkaTopicRetention, cfg.KafkaTopicReplicationFactor, cfg.RelayHTTPAddr)
	}
	if cfg.RelayLeaseDuration != 45*time.Second || cfg.RelayPollInterval != 2*time.Second || cfg.RelayBatchSize != 75 || cfg.RelayMaxRetries != 7 || cfg.RelayInitialBackoff != 3*time.Second || cfg.RelayMaxBackoff != 2*time.Minute {
		t.Fatalf("relay config = (%v, %v, %d, %d, %v, %v)", cfg.RelayLeaseDuration, cfg.RelayPollInterval, cfg.RelayBatchSize, cfg.RelayMaxRetries, cfg.RelayInitialBackoff, cfg.RelayMaxBackoff)
	}
}

func TestLoadUsesLocalProcessDefaultsInTestMode(t *testing.T) {
	t.Setenv("ENV", "test")
	t.Setenv("HTTP_ADDR", "")
	t.Setenv("REDIS_ADDR", "")
	t.Setenv("KAFKA_BROKERS", "")

	cfg, err := config.Load()
	if err != nil {
		t.Fatalf("Load() error = %v", err)
	}
	if cfg.HTTPAddr != ":8080" || cfg.RedisDB != 0 {
		t.Fatalf("process defaults = (%q, %d), want (:8080, 0)", cfg.HTTPAddr, cfg.RedisDB)
	}
	if cfg.DemoUIEnabled {
		t.Fatal("DemoUIEnabled = true, want false by default")
	}
	if cfg.KafkaPublishTimeout != 5*time.Second || cfg.KafkaTopicPartitions != 8 || cfg.KafkaTopicRetention != 7*24*time.Hour || cfg.KafkaTopicReplicationFactor != 1 || cfg.RelayHTTPAddr != ":8081" {
		t.Fatalf("Kafka/Relay HTTP defaults = (%v, %d, %v, %d, %q)", cfg.KafkaPublishTimeout, cfg.KafkaTopicPartitions, cfg.KafkaTopicRetention, cfg.KafkaTopicReplicationFactor, cfg.RelayHTTPAddr)
	}
	if cfg.RelayLeaseDuration != 30*time.Second || cfg.RelayPollInterval != time.Second || cfg.RelayBatchSize != 100 || cfg.RelayMaxRetries != 5 || cfg.RelayInitialBackoff != time.Second || cfg.RelayMaxBackoff != time.Minute {
		t.Fatalf("relay defaults = (%v, %v, %d, %d, %v, %v)", cfg.RelayLeaseDuration, cfg.RelayPollInterval, cfg.RelayBatchSize, cfg.RelayMaxRetries, cfg.RelayInitialBackoff, cfg.RelayMaxBackoff)
	}
}

func TestLoadRelayRequiresLeaseToCoverBothTopicDeadlines(t *testing.T) {
	t.Setenv("ENV", "test")
	t.Setenv("RELAY_LEASE_DURATION", "10s")
	t.Setenv("KAFKA_PUBLISH_TIMEOUT", "5s")

	if _, err := config.LoadRelay(); err == nil || !strings.Contains(err.Error(), "two topic publish timeouts") {
		t.Fatalf("LoadRelay() error = %v, want lease/publish-timeout validation", err)
	}
}

func TestLoadRejectsMissingRedisOutsideTestMode(t *testing.T) {
	t.Setenv("ENV", "production")
	t.Setenv("MYSQL_CLUSTER_0_DSN", "user:pass@tcp(mysql-0:3306)/bookshelf")
	t.Setenv("MYSQL_CLUSTER_1_DSN", "user:pass@tcp(mysql-1:3306)/bookshelf")
	t.Setenv("REDIS_ADDR", "")
	t.Setenv("KAFKA_BROKERS", "kafka:9092")

	if _, err := config.Load(); err == nil || !strings.Contains(err.Error(), "REDIS_ADDR") {
		t.Fatalf("Load() error = %v, want missing Redis error", err)
	}
}

func TestLoadRejectsMissingKafkaOutsideTestMode(t *testing.T) {
	t.Setenv("ENV", "production")
	t.Setenv("MYSQL_CLUSTER_0_DSN", "user:pass@tcp(mysql-0:3306)/bookshelf")
	t.Setenv("MYSQL_CLUSTER_1_DSN", "user:pass@tcp(mysql-1:3306)/bookshelf")
	t.Setenv("REDIS_ADDR", "redis:6379")
	t.Setenv("KAFKA_BROKERS", "")

	if _, err := config.Load(); err == nil || !strings.Contains(err.Error(), "KAFKA_BROKERS") {
		t.Fatalf("Load() error = %v, want missing Kafka error", err)
	}
}

func TestLoadRejectsInvalidProcessSettings(t *testing.T) {
	t.Setenv("ENV", "test")

	for _, test := range []struct {
		name  string
		key   string
		value string
	}{
		{name: "redis database", key: "REDIS_DB", value: "-1"},
		{name: "demo UI", key: "DEMO_UI_ENABLED", value: "sometimes"},
		{name: "relay batch", key: "RELAY_BATCH_SIZE", value: "0"},
		{name: "relay retries", key: "RELAY_MAX_RETRIES", value: "65536"},
		{name: "relay lease", key: "RELAY_LEASE_DURATION", value: "never"},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Setenv(test.key, test.value)
			if _, err := config.Load(); err == nil {
				t.Fatalf("Load() error = nil for %s=%q", test.key, test.value)
			}
		})
	}
}

func TestProcessLoadersRequireOnlyTheirDependencies(t *testing.T) {
	t.Setenv("ENV", "production")
	t.Setenv("MYSQL_CLUSTER_0_DSN", "user:pass@tcp(mysql-0:3306)/bookshelf")
	t.Setenv("MYSQL_CLUSTER_1_DSN", "user:pass@tcp(mysql-1:3306)/bookshelf")
	t.Setenv("REDIS_ADDR", "redis:6379")
	t.Setenv("KAFKA_BROKERS", "")
	if _, err := config.LoadAPI(); err != nil {
		t.Fatalf("LoadAPI() error = %v, want no Kafka dependency", err)
	}

	t.Setenv("REDIS_ADDR", "")
	t.Setenv("KAFKA_BROKERS", "kafka:9092")
	if _, err := config.LoadRelay(); err != nil {
		t.Fatalf("LoadRelay() error = %v, want no Redis dependency", err)
	}

	t.Setenv("REDIS_ADDR", "")
	t.Setenv("KAFKA_BROKERS", "")
	if _, err := config.LoadMigration(); err != nil {
		t.Fatalf("LoadMigration() error = %v, want only MySQL dependencies", err)
	}
}

func TestLoadAPIIgnoresMalformedRelaySettings(t *testing.T) {
	t.Setenv("ENV", "test")
	for _, test := range []struct {
		name  string
		key   string
		value string
	}{
		{name: "Kafka brokers", key: "KAFKA_BROKERS", value: "broker-0:9092,,broker-1:9092"},
		{name: "Relay lease", key: "RELAY_LEASE_DURATION", value: "never"},
		{name: "Relay poll", key: "RELAY_POLL_INTERVAL", value: "never"},
		{name: "Relay batch", key: "RELAY_BATCH_SIZE", value: "0"},
		{name: "Relay retries", key: "RELAY_MAX_RETRIES", value: "65536"},
		{name: "Relay initial backoff", key: "RELAY_INITIAL_BACKOFF", value: "never"},
		{name: "Relay max backoff", key: "RELAY_MAX_BACKOFF", value: "never"},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Setenv(test.key, test.value)
			if _, err := config.LoadAPI(); err != nil {
				t.Fatalf("LoadAPI() error = %v, want %s ignored", err, test.key)
			}
		})
	}
}

func TestLoadRelayIgnoresMalformedAPISettings(t *testing.T) {
	t.Setenv("ENV", "test")
	for _, test := range []struct {
		name  string
		key   string
		value string
	}{
		{name: "trusted headers", key: "DEV_TRUSTED_HEADERS", value: "sometimes"},
		{name: "HTTP address", key: "HTTP_ADDR", value: " \t "},
		{name: "slot map", key: "SLOT_MAP", value: "not-a-slot-map"},
		{name: "Redis database", key: "REDIS_DB", value: "-1"},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Setenv(test.key, test.value)
			if _, err := config.LoadRelay(); err != nil {
				t.Fatalf("LoadRelay() error = %v, want %s ignored", err, test.key)
			}
		})
	}
}

func TestLoadMigrationIgnoresMalformedNonMigrationSettings(t *testing.T) {
	t.Setenv("ENV", "test")
	for _, test := range []struct {
		name  string
		key   string
		value string
	}{
		{name: "trusted headers", key: "DEV_TRUSTED_HEADERS", value: "sometimes"},
		{name: "HTTP address", key: "HTTP_ADDR", value: " \t "},
		{name: "slot map", key: "SLOT_MAP", value: "not-a-slot-map"},
		{name: "Redis database", key: "REDIS_DB", value: "-1"},
		{name: "Kafka brokers", key: "KAFKA_BROKERS", value: "broker-0:9092,,broker-1:9092"},
		{name: "Relay lease", key: "RELAY_LEASE_DURATION", value: "never"},
		{name: "Relay poll", key: "RELAY_POLL_INTERVAL", value: "never"},
		{name: "Relay batch", key: "RELAY_BATCH_SIZE", value: "0"},
		{name: "Relay retries", key: "RELAY_MAX_RETRIES", value: "65536"},
		{name: "Relay initial backoff", key: "RELAY_INITIAL_BACKOFF", value: "never"},
		{name: "Relay max backoff", key: "RELAY_MAX_BACKOFF", value: "never"},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Setenv(test.key, test.value)
			if _, err := config.LoadMigration(); err != nil {
				t.Fatalf("LoadMigration() error = %v, want %s ignored", err, test.key)
			}
		})
	}
}

func TestLoadAllowsMissingMySQLDSNsOnlyInTestMode(t *testing.T) {
	t.Setenv("ENV", "test")
	t.Setenv("MYSQL_CLUSTER_0_DSN", "")
	t.Setenv("MYSQL_CLUSTER_1_DSN", "")
	t.Setenv("SLOT_MAP", alternatingSlots())

	if _, err := config.Load(); err != nil {
		t.Fatalf("Load() error = %v, want test mode to allow empty DSNs", err)
	}
}

func TestLoadRejectsMissingMySQLDSNOutsideTestMode(t *testing.T) {
	t.Setenv("ENV", "development")
	t.Setenv("MYSQL_CLUSTER_0_DSN", "user:pass@tcp(mysql-0:3306)/bookshelf")
	t.Setenv("MYSQL_CLUSTER_1_DSN", "")
	t.Setenv("SLOT_MAP", alternatingSlots())

	if _, err := config.Load(); err == nil {
		t.Fatal("Load() error = nil, want missing MySQL DSN error")
	}
}

func TestLoadRejectsIncompleteSlotMap(t *testing.T) {
	t.Setenv("ENV", "test")
	t.Setenv("SLOT_MAP", strings.Repeat("0,", 254)+"0")

	if _, err := config.Load(); err == nil {
		t.Fatal("Load() error = nil, want incomplete slot map error")
	}
}

func TestLoadRejectsUnknownSlotCluster(t *testing.T) {
	t.Setenv("ENV", "test")
	mapValue := strings.Split(alternatingSlots(), ",")
	mapValue[127] = "2"
	t.Setenv("SLOT_MAP", strings.Join(mapValue, ","))

	if _, err := config.Load(); err == nil {
		t.Fatal("Load() error = nil, want unknown slot cluster error")
	}
}

func TestLoadRejectsInvalidPoolAndDuration(t *testing.T) {
	t.Setenv("ENV", "test")
	t.Setenv("SLOT_MAP", alternatingSlots())
	t.Setenv("MYSQL_MAX_OPEN_CONNS", "zero")
	if _, err := config.Load(); err == nil {
		t.Fatal("Load() error = nil, want invalid pool size error")
	}

	t.Setenv("MYSQL_MAX_OPEN_CONNS", "1")
	t.Setenv("MYSQL_CONN_MAX_LIFETIME", "later")
	if _, err := config.Load(); err == nil {
		t.Fatal("Load() error = nil, want invalid duration error")
	}
}

func TestLoadRejectsTrustedHeadersInProduction(t *testing.T) {
	t.Setenv("ENV", "production")
	t.Setenv("MYSQL_CLUSTER_0_DSN", "user:pass@tcp(mysql-0:3306)/bookshelf")
	t.Setenv("MYSQL_CLUSTER_1_DSN", "user:pass@tcp(mysql-1:3306)/bookshelf")
	t.Setenv("SLOT_MAP", alternatingSlots())
	t.Setenv("DEV_TRUSTED_HEADERS", "true")
	t.Setenv("REDIS_ADDR", "redis:6379")
	t.Setenv("KAFKA_BROKERS", "kafka:9092")

	for name, load := range map[string]func() (config.Config, error){
		"full": config.Load,
		"API":  config.LoadAPI,
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := load(); err == nil || !strings.Contains(err.Error(), "DEV_TRUSTED_HEADERS") {
				t.Fatalf("loader error = %v, want production trusted headers error", err)
			}
		})
	}
}

func TestLoadRejectsTrustedHeadersOutsideRecognizedDevelopmentModes(t *testing.T) {
	for _, environment := range []string{"prod", "Production"} {
		t.Run(environment, func(t *testing.T) {
			t.Setenv("ENV", environment)
			t.Setenv("MYSQL_CLUSTER_0_DSN", "user:pass@tcp(mysql-0:3306)/bookshelf")
			t.Setenv("MYSQL_CLUSTER_1_DSN", "user:pass@tcp(mysql-1:3306)/bookshelf")
			t.Setenv("SLOT_MAP", alternatingSlots())
			t.Setenv("DEV_TRUSTED_HEADERS", "true")

			if _, err := config.Load(); err == nil {
				t.Fatalf("Load() error = nil, want trusted headers rejected for ENV=%q", environment)
			}
		})
	}
}

func alternatingSlots() string {
	slots := make([]string, 256)
	for i := range slots {
		slots[i] = string(rune('0' + (i & 1)))
	}
	return strings.Join(slots, ",")
}
