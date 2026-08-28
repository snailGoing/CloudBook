//go:build integration

package integration_test

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	mysqldriver "github.com/go-sql-driver/mysql"
	"github.com/snailGoing/CloudBook/internal/domain"
	"github.com/snailGoing/CloudBook/internal/routing"
	mysqlstore "github.com/snailGoing/CloudBook/internal/storage/mysql"
)

func TestBothMySQLClustersHaveIdempotentV7Schema(t *testing.T) {
	for cluster := 0; cluster < 2; cluster++ {
		t.Run(fmt.Sprintf("cluster-%d", cluster), func(t *testing.T) {
			db := openTestDB(t, cluster)
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()

			// Break caught: migration DDL that is not repeatable on a real MySQL 8 server.
			if err := mysqlstore.MigrateCluster(ctx, db); err != nil {
				t.Fatalf("first MigrateCluster() error = %v", err)
			}
			if err := mysqlstore.MigrateCluster(ctx, db); err != nil {
				t.Fatalf("second MigrateCluster() error = %v", err)
			}

			var coreTables int
			if err := db.QueryRowContext(ctx, `SELECT COUNT(*) FROM information_schema.tables
				WHERE table_schema=DATABASE() AND (table_name LIKE 'user_book_state\\_%' OR table_name='user_sync_clock' OR table_name LIKE 'outbox_event\\_%')`).Scan(&coreTables); err != nil {
				t.Fatalf("count core tables: %v", err)
			}
			var schemaTables int
			if err := db.QueryRowContext(ctx, `SELECT COUNT(*) FROM information_schema.tables WHERE table_schema=DATABASE() AND table_name='schema_version'`).Scan(&schemaTables); err != nil {
				t.Fatalf("count schema_version tables: %v", err)
			}
			version, err := mysqlstore.SchemaVersion(ctx, db)
			if err != nil {
				t.Fatalf("SchemaVersion() error = %v", err)
			}
			if coreTables != 133 || schemaTables != 1 || version != 7 {
				t.Fatalf("schema core/metadata/version = %d/%d/%d, want 133/1/7", coreTables, schemaTables, version)
			}
		})
	}
}

func TestMigrateRepairsLegacyClaimTokenAndRejectsOtherSchemaDrift(t *testing.T) {
	t.Run("repairs legacy Outbox tables idempotently", func(t *testing.T) {
		db := openTemporarySchemaDB(t, 0)
		legacyDDL := strings.Replace(mysqlstore.OutboxTableDDL("outbox_event_00"), "  claim_token BINARY(16) NULL,\n", "", 1)
		if legacyDDL == mysqlstore.OutboxTableDDL("outbox_event_00") {
			t.Fatal("legacy Outbox fixture did not remove claim_token")
		}
		if _, err := db.Exec(legacyDDL); err != nil {
			t.Fatalf("create legacy Outbox table: %v", err)
		}

		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		if err := mysqlstore.MigrateCluster(ctx, db); err != nil {
			t.Fatalf("MigrateCluster(legacy Outbox) error = %v", err)
		}
		if err := mysqlstore.MigrateCluster(ctx, db); err != nil {
			t.Fatalf("MigrateCluster(repeated upgrade) error = %v", err)
		}
		var columns int
		if err := db.QueryRowContext(ctx, `SELECT COUNT(*) FROM information_schema.columns
			WHERE table_schema=DATABASE() AND table_name='outbox_event_00' AND column_name='claim_token'
				AND column_type='binary(16)' AND is_nullable='YES'`).Scan(&columns); err != nil {
			t.Fatalf("inspect upgraded claim_token: %v", err)
		}
		if columns != 1 {
			t.Fatalf("matching claim_token columns = %d, want 1", columns)
		}
	})

	t.Run("rejects incompatible existing columns before recording v7", func(t *testing.T) {
		db := openTemporarySchemaDB(t, 0)
		driftedDDL := strings.Replace(mysqlstore.SyncClockDDL(), "current_cache_ver BIGINT UNSIGNED", "current_cache_ver BIGINT", 1)
		if driftedDDL == mysqlstore.SyncClockDDL() {
			t.Fatal("drifted clock fixture did not change current_cache_ver")
		}
		if _, err := db.Exec(driftedDDL); err != nil {
			t.Fatalf("create drifted clock table: %v", err)
		}

		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		err := mysqlstore.MigrateCluster(ctx, db)
		if err == nil || !strings.Contains(err.Error(), "schema drift") {
			t.Fatalf("MigrateCluster(drifted clock) error = %v, want schema drift", err)
		}
		version, versionErr := mysqlstore.SchemaVersion(ctx, db)
		if versionErr != nil {
			t.Fatalf("SchemaVersion() error = %v", versionErr)
		}
		if version != 0 {
			t.Fatalf("SchemaVersion() = %d after rejected drift, want 0", version)
		}
	})
}

func openTemporarySchemaDB(t *testing.T, cluster int) *sql.DB {
	t.Helper()
	port := 33060 + cluster
	adminDSN := envOr(fmt.Sprintf("MYSQL_CLUSTER_%d_ADMIN_TEST_DSN", cluster), fmt.Sprintf("root:bookshelf-local-root@tcp(127.0.0.1:%d)/?parseTime=true&loc=UTC", port))
	adminConfig, err := mysqldriver.ParseDSN(adminDSN)
	if err != nil {
		t.Fatalf("parse MySQL cluster %d admin DSN: %v", cluster, err)
	}
	adminConfig.DBName = ""
	admin, err := sql.Open("mysql", adminConfig.FormatDSN())
	if err != nil {
		t.Fatalf("open MySQL cluster %d admin connection: %v", cluster, err)
	}
	t.Cleanup(func() { _ = admin.Close() })

	database := fmt.Sprintf("bookshelf_schema_test_%d_%x", os.Getpid(), uniqueSequence.Add(1))
	if _, err := admin.Exec("CREATE DATABASE `" + database + "` CHARACTER SET utf8mb4"); err != nil {
		t.Fatalf("create temporary schema database: %v", err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if _, err := admin.ExecContext(ctx, "DROP DATABASE `"+database+"`"); err != nil {
			t.Errorf("drop temporary schema database %s: %v", database, err)
		}
	})

	adminConfig.DBName = database
	db, err := sql.Open("mysql", adminConfig.FormatDSN())
	if err != nil {
		t.Fatalf("open temporary schema database: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })
	return db
}

func TestRealMySQLUploadNOWAITCASChunkingNoChangeAndAtomicRollback(t *testing.T) {
	userID := uniqueUserID()
	cleanupUser(t, userID)
	router := testRouter(t)
	route := router.Route(userID)
	repository := mysqlstore.NewRepository()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := repository.EnsureAccount(ctx, route, userID); err != nil {
		t.Fatalf("EnsureAccount() error = %v", err)
	}

	lockTx, err := route.Writer.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		t.Fatalf("begin lock transaction: %v", err)
	}
	if _, err := lockTx.ExecContext(ctx, `SELECT current_cache_ver FROM user_sync_clock WHERE slot_id=? AND user_id=? FOR UPDATE`, route.SlotID, userID); err != nil {
		_ = lockTx.Rollback()
		t.Fatalf("hold clock lock: %v", err)
	}
	_, err = repository.Upload(ctx, route, userID, normalizedAdds(0, 9000, 1))
	if !errors.Is(err, domain.ErrSyncBusy) {
		_ = lockTx.Rollback()
		t.Fatalf("Upload(under lock) error = %v, want %v", err, domain.ErrSyncBusy)
	}
	if err := lockTx.Rollback(); err != nil {
		t.Fatalf("release clock lock: %v", err)
	}

	batch := normalizedAdds(0, 10000, 51)
	outcome, err := repository.Upload(ctx, route, userID, batch)
	if err != nil {
		t.Fatalf("Upload(51 states) error = %v", err)
	}
	if outcome.CacheVersion != 1 || len(outcome.Results) != 51 {
		t.Fatalf("Upload(51 states) outcome = %#v, want version 1 with 51 results", outcome)
	}
	assertDurableCounts(t, route, userID, 1, 51, 1)

	if _, err := repository.Upload(ctx, route, userID, normalizedAdds(0, 20000, 1)); !errors.Is(err, domain.ErrCacheVersionStale) {
		t.Fatalf("Upload(stale) error = %v, want %v", err, domain.ErrCacheVersionStale)
	}
	assertDurableCounts(t, route, userID, 1, 51, 1)

	noChange, err := repository.Upload(ctx, route, userID, domain.NormalizedUpload{
		CacheVersion: 1,
		DeviceID:     batch.DeviceID,
		ReceivedAtMS: batch.ReceivedAtMS,
		Items:        append([]domain.NormalizedItem(nil), batch.Items...),
	})
	if err != nil {
		t.Fatalf("Upload(no change) error = %v", err)
	}
	if noChange.CacheVersion != 1 {
		t.Fatalf("Upload(no change) version = %d, want 1", noChange.CacheVersion)
	}
	assertDurableCounts(t, route, userID, 1, 51, 1)

	trigger := fmt.Sprintf("integration_fail_outbox_%x", uniqueSequence.Add(1))
	triggerExists := false
	createTrigger := fmt.Sprintf(`CREATE TRIGGER %s BEFORE INSERT ON %s FOR EACH ROW BEGIN
		IF NEW.slot_id = %d AND NEW.user_id = %d THEN
			SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT='integration rollback';
		END IF;
	END`, trigger, route.OutboxTable, route.SlotID, userID)
	if _, err := route.Writer.ExecContext(ctx, createTrigger); err != nil {
		t.Fatalf("create rollback trigger: %v", err)
	}
	triggerExists = true
	t.Cleanup(func() {
		if !triggerExists {
			return
		}
		cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cleanupCancel()
		if _, err := route.Writer.ExecContext(cleanupCtx, `DROP TRIGGER IF EXISTS `+trigger); err != nil {
			t.Errorf("cleanup rollback trigger %s: %v", trigger, err)
		}
	})
	otherUserID := userID + 1
	otherRoute := router.Route(otherUserID)
	for otherRoute.ClusterID != route.ClusterID || otherRoute.OutboxTable != route.OutboxTable {
		otherUserID++
		otherRoute = router.Route(otherUserID)
	}
	cleanupUser(t, otherUserID)
	if err := repository.EnsureAccount(ctx, otherRoute, otherUserID); err != nil {
		t.Fatalf("EnsureAccount(unrelated user) error = %v", err)
	}
	if _, err := repository.Upload(ctx, otherRoute, otherUserID, normalizedAdds(0, 29000, 1)); err != nil {
		t.Fatalf("Upload(unrelated user sharing Outbox table) error = %v", err)
	}
	if _, err := repository.Upload(ctx, route, userID, normalizedAdds(1, 30000, 1)); err == nil || !strings.Contains(err.Error(), "insert Outbox event") {
		t.Fatalf("Upload(triggered Outbox failure) error = %v, want insert failure", err)
	}
	if _, err := route.Writer.ExecContext(ctx, `DROP TRIGGER IF EXISTS `+trigger); err != nil {
		t.Fatalf("drop rollback trigger: %v", err)
	}
	triggerExists = false
	assertDurableCounts(t, route, userID, 1, 51, 1)
}

func TestLoadPullUsesOneConsistentMySQLSnapshot(t *testing.T) {
	userID := uniqueUserID()
	cleanupUser(t, userID)
	route := testRoute(t, userID)
	repository := mysqlstore.NewRepository()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	if err := repository.EnsureAccount(ctx, route, userID); err != nil {
		t.Fatalf("EnsureAccount() error = %v", err)
	}
	if _, err := repository.Upload(ctx, route, userID, normalizedAdds(0, 40000, 1)); err != nil {
		t.Fatalf("seed Upload() error = %v", err)
	}

	lockConn, err := route.Writer.Conn(ctx)
	if err != nil {
		t.Fatalf("open locking connection: %v", err)
	}
	defer lockConn.Close()
	if _, err := lockConn.ExecContext(ctx, `LOCK TABLES `+route.StateTable+` WRITE`); err != nil {
		t.Fatalf("lock state table: %v", err)
	}
	locked := true
	t.Cleanup(func() {
		if locked {
			_, _ = lockConn.ExecContext(context.Background(), "UNLOCK TABLES")
		}
	})

	type result struct {
		projection domain.PullProjection
		err        error
	}
	resultCh := make(chan result, 1)
	go func() {
		projection, err := repository.LoadPull(ctx, route, userID, nil)
		resultCh <- result{projection: projection, err: err}
	}()
	waitForBlockedStateRead(t, route.Writer, route.StateTable)
	if _, err := lockConn.ExecContext(ctx, `UPDATE `+route.StateTable+` SET book_name='Changed after snapshot' WHERE slot_id=? AND user_id=?`, route.SlotID, userID); err != nil {
		t.Fatalf("update state while pull is blocked: %v", err)
	}
	if _, err := lockConn.ExecContext(ctx, "UNLOCK TABLES"); err != nil {
		t.Fatalf("unlock state table: %v", err)
	}
	locked = false

	got := <-resultCh
	if got.err != nil {
		t.Fatalf("LoadPull() error = %v", got.err)
	}
	if got.projection.TargetVersion != 1 || len(got.projection.States) != 1 || got.projection.States[0].BookName == "Changed after snapshot" {
		t.Fatalf("LoadPull() projection = %#v, want version-1 state from snapshot", got.projection)
	}
}

func normalizedAdds(cacheVersion, firstBook uint64, count int) domain.NormalizedUpload {
	now := time.Now().UnixMilli()
	upload := domain.NormalizedUpload{CacheVersion: cacheVersion, DeviceID: testDeviceID, ReceivedAtMS: now, Items: make([]domain.NormalizedItem, count)}
	for index := range upload.Items {
		bookID := firstBook + uint64(index)
		upload.Items[index] = domain.NormalizedItem{
			OriginalIndex: index, OpID: uniqueUUID(), BookID: bookID, Type: domain.Add,
			EffectiveChangedAtMS: now, BookName: fmt.Sprintf("Chunked Book %d", bookID), Author: "Integration Author",
		}
	}
	return upload
}

func assertDurableCounts(t *testing.T, route routing.Route, userID, version, states, outbox uint64) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	var gotVersion, gotStates, gotOutbox uint64
	if err := route.Writer.QueryRowContext(ctx, "SELECT current_cache_ver FROM user_sync_clock WHERE slot_id=? AND user_id=?", route.SlotID, userID).Scan(&gotVersion); err != nil {
		t.Fatalf("read durable version: %v", err)
	}
	if err := route.Writer.QueryRowContext(ctx, "SELECT COUNT(*) FROM `"+route.StateTable+"` WHERE slot_id=? AND user_id=?", route.SlotID, userID).Scan(&gotStates); err != nil {
		t.Fatalf("read durable states: %v", err)
	}
	if err := route.Writer.QueryRowContext(ctx, "SELECT COUNT(*) FROM `"+route.OutboxTable+"` WHERE slot_id=? AND user_id=?", route.SlotID, userID).Scan(&gotOutbox); err != nil {
		t.Fatalf("read durable Outbox: %v", err)
	}
	if gotVersion != version || gotStates != states || gotOutbox != outbox {
		t.Fatalf("durable version/state/outbox = %d/%d/%d, want %d/%d/%d", gotVersion, gotStates, gotOutbox, version, states, outbox)
	}
}

func waitForBlockedStateRead(t *testing.T, db *sql.DB, table string) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		var count int
		err := db.QueryRowContext(ctx, `SELECT COUNT(*) FROM information_schema.processlist WHERE INFO LIKE ?`, "%FROM `"+table+"`%").Scan(&count)
		cancel()
		if err == nil && count > 0 {
			return
		}
		time.Sleep(25 * time.Millisecond)
	}
	t.Fatalf("LoadPull state query for %s did not reach MySQL", table)
}
