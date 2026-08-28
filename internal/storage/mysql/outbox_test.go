package mysql_test

import (
	"context"
	"errors"
	"regexp"
	"testing"
	"time"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/snailGoing/CloudBook/internal/domain"
	mysqlstore "github.com/snailGoing/CloudBook/internal/storage/mysql"
)

const (
	claimQuery  = `SELECT candidate.event_id, candidate.slot_id, candidate.user_id, candidate.cache_ver, candidate.trace_id, candidate.source_device_id, candidate.payload, candidate.retry_count, candidate.available_at, candidate.created_at\s+FROM ` + "`outbox_event_01`" + ` AS candidate\s+WHERE \(\(candidate.status = \? AND candidate.available_at <= \?\)\s+OR \(candidate.status = \? AND candidate.available_at <= \?\)\)\s+AND NOT EXISTS \(SELECT 1 FROM ` + "`outbox_event_01`" + ` AS older\s+WHERE older.slot_id = candidate.slot_id AND older.user_id = candidate.user_id\s+AND older.cache_ver < candidate.cache_ver AND older.status IN \(\?, \?\)\)\s+ORDER BY candidate.available_at ASC, candidate.cache_ver ASC, candidate.event_id ASC\s+LIMIT \? FOR UPDATE SKIP LOCKED`
	claimUpdate = `UPDATE ` + "`outbox_event_01`" + `\s+SET status = \?, available_at = \?, claim_token = \?\s+WHERE event_id IN \(\?\) AND status IN \(\?, \?\)`
	markSent    = `UPDATE ` + "`outbox_event_01`" + `\s+SET status = \?, published_at = \?, last_error_code = NULL, claim_token = NULL\s+WHERE event_id = \? AND status = \? AND claim_token = \?`
	markFailed  = `UPDATE ` + "`outbox_event_01`" + `\s+SET status = \?, retry_count = \?, available_at = \?, last_error_code = \?, published_at = NULL, claim_token = NULL\s+WHERE event_id = \? AND status = \? AND claim_token = \?`
)

func TestOutboxClaimLocksEligibleEventsAndCommitsLeaseBeforeReturning(t *testing.T) {
	db, mock := newMockDB(t)
	now := time.Date(2026, 8, 27, 1, 2, 3, 0, time.UTC)
	leaseUntil := now.Add(30 * time.Second)
	createdAt := now.Add(-5 * time.Second)
	eventID := []byte{0x01, 0x9a, 0x12, 0x34, 0x56, 0x78, 0x7a, 0xbc, 0x8d, 0xef, 0, 1, 2, 3, 4, 5}
	traceID := []byte{0x01, 0x9a, 0x12, 0x34, 0x56, 0x79, 0x7a, 0xbc, 0x8d, 0xef, 0, 1, 2, 3, 4, 6}
	deviceID := mustUUIDBytes(t, uploadDeviceID)
	payload := `{"cache_version":"9","changes":[{"book_id":"7","type":"ADD"}]}`

	mock.ExpectBegin()
	mock.ExpectQuery(claimQuery).
		WithArgs(uint8(0), now, uint8(1), now, uint8(0), uint8(1), 10).
		WillReturnRows(sqlmock.NewRows([]string{
			"event_id", "slot_id", "user_id", "cache_ver", "trace_id", "source_device_id", "payload", "retry_count", "available_at", "created_at",
		}).AddRow(eventID, uint16(17), uint64(9), uint64(9), traceID, deviceID, payload, uint16(2), now.Add(-time.Second), createdAt)).
		RowsWillBeClosed()
	mock.ExpectExec(claimUpdate).
		WithArgs(uint8(1), leaseUntil, sqlmock.AnyArg(), eventID, uint8(0), uint8(1)).
		WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectCommit()

	events, err := mysqlstore.NewRepository().Claim(context.Background(), uploadRoute(db), now, leaseUntil, 10)
	if err != nil {
		t.Fatalf("Claim() error = %v", err)
	}
	if len(events) != 1 {
		t.Fatalf("Claim() events = %#v, want one event", events)
	}
	got := events[0]
	if string(got.EventID[:]) != string(eventID) || got.SlotID != 17 || got.UserID != 9 || got.CacheVersion != 9 || string(got.TraceID[:]) != string(traceID) || string(got.SourceDeviceID[:]) != string(deviceID) || string(got.Payload) != payload || got.RetryCount != 2 || !got.CreatedAt.Equal(createdAt) {
		t.Fatalf("Claim() event = %#v, want fully materialized event", got)
	}
	if got.ClaimToken == (domain.UUID{}) {
		t.Fatal("Claim() returned a zero ownership token")
	}
}

func TestOutboxClaimCommitsEmptySelectionWithoutUpdate(t *testing.T) {
	db, mock := newMockDB(t)
	now := time.Date(2026, 8, 27, 1, 2, 3, 0, time.UTC)
	mock.ExpectBegin()
	mock.ExpectQuery(claimQuery).
		WithArgs(uint8(0), now, uint8(1), now, uint8(0), uint8(1), 5).
		WillReturnRows(sqlmock.NewRows([]string{
			"event_id", "slot_id", "user_id", "cache_ver", "trace_id", "source_device_id", "payload", "retry_count", "available_at", "created_at",
		})).RowsWillBeClosed()
	mock.ExpectCommit()

	events, err := mysqlstore.NewRepository().Claim(context.Background(), uploadRoute(db), now, now.Add(time.Minute), 5)
	if err != nil || len(events) != 0 {
		t.Fatalf("Claim() = %#v, %v, want empty success", events, err)
	}
}

func TestOutboxClaimRollsBackWhenLeaseUpdateFails(t *testing.T) {
	db, mock := newMockDB(t)
	now := time.Date(2026, 8, 27, 1, 2, 3, 0, time.UTC)
	eventID := []byte{0x01, 0x9a, 0x12, 0x34, 0x56, 0x78, 0x7a, 0xbc, 0x8d, 0xef, 0, 1, 2, 3, 4, 5}
	mock.ExpectBegin()
	mock.ExpectQuery(claimQuery).
		WithArgs(uint8(0), now, uint8(1), now, uint8(0), uint8(1), 1).
		WillReturnRows(sqlmock.NewRows([]string{
			"event_id", "slot_id", "user_id", "cache_ver", "trace_id", "source_device_id", "payload", "retry_count", "available_at", "created_at",
		}).AddRow(eventID, uint16(17), uint64(9), uint64(9), eventID, mustUUIDBytes(t, uploadDeviceID), `{}`, uint16(0), now, now.Add(-time.Second))).
		RowsWillBeClosed()
	mock.ExpectExec(claimUpdate).WillReturnError(errors.New("lease update failed"))
	mock.ExpectRollback()

	_, err := mysqlstore.NewRepository().Claim(context.Background(), uploadRoute(db), now, now.Add(time.Minute), 1)
	if err == nil {
		t.Fatal("Claim() error = nil, want lease update failure")
	}
}

func TestOutboxMarkSentTransitionsOnlyProcessingEvent(t *testing.T) {
	db, mock := newMockDB(t)
	publishedAt := time.Date(2026, 8, 27, 1, 2, 3, 0, time.UTC)
	eventID := domain.UUID{0x01, 0x9a, 0x12, 0x34, 0x56, 0x78, 0x7a, 0xbc, 0x8d, 0xef, 0, 1, 2, 3, 4, 5}
	claimToken := domain.UUID{9, 8, 7, 6}
	mock.ExpectExec(markSent).
		WithArgs(uint8(2), publishedAt, eventID[:], uint8(1), claimToken[:]).
		WillReturnResult(sqlmock.NewResult(0, 1))

	if err := mysqlstore.NewRepository().MarkSent(context.Background(), uploadRoute(db), domain.OutboxEvent{EventID: eventID, ClaimToken: claimToken}, publishedAt); err != nil {
		t.Fatalf("MarkSent() error = %v", err)
	}
}

func TestOutboxMarkFailedPersistsOnlyStableCategoryAndSupportsDead(t *testing.T) {
	tests := []struct {
		name   string
		dead   bool
		status uint8
	}{
		{name: "retry pending", status: 0},
		{name: "terminal dead", dead: true, status: 3},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			db, mock := newMockDB(t)
			eventID := domain.UUID{0x01, 0x9a, 0x12, 0x34, 0x56, 0x78, 0x7a, 0xbc, 0x8d, 0xef, 0, 1, 2, 3, 4, 5}
			claimToken := domain.UUID{9, 8, 7, 6}
			availableAt := time.Date(2026, 8, 27, 1, 3, 3, 0, time.UTC)
			mock.ExpectExec(markFailed).
				WithArgs(tt.status, uint16(3), availableAt, "BROKER_UNAVAILABLE", eventID[:], uint8(1), claimToken[:]).
				WillReturnResult(sqlmock.NewResult(0, 1))

			err := mysqlstore.NewRepository().MarkFailed(context.Background(), uploadRoute(db), domain.OutboxEvent{EventID: eventID, ClaimToken: claimToken}, 3, availableAt, "BROKER_UNAVAILABLE", tt.dead)
			if err != nil {
				t.Fatalf("MarkFailed() error = %v", err)
			}
		})
	}
}

func TestOutboxMarkFailedRejectsRawErrorWithoutDatabaseWrite(t *testing.T) {
	db, _ := newMockDB(t)
	eventID := domain.UUID{1}
	err := mysqlstore.NewRepository().MarkFailed(context.Background(), uploadRoute(db), domain.OutboxEvent{EventID: eventID, ClaimToken: domain.UUID{2}}, 3, time.Now(), "dial tcp kafka.internal:9092", false)
	if err == nil || !regexp.MustCompile(`stable error code`).MatchString(err.Error()) {
		t.Fatalf("MarkFailed() error = %v, want stable-category validation", err)
	}
}

func TestOutboxOldWorkerCannotOverwriteReclaimedLease(t *testing.T) {
	db, mock := newMockDB(t)
	event := domain.OutboxEvent{EventID: domain.UUID{1}, ClaimToken: domain.UUID{2}}
	mock.ExpectExec(markSent).
		WithArgs(uint8(2), sqlmock.AnyArg(), event.EventID[:], uint8(1), event.ClaimToken[:]).
		WillReturnResult(sqlmock.NewResult(0, 0))

	err := mysqlstore.NewRepository().MarkSent(context.Background(), uploadRoute(db), event, time.Now())
	if err == nil || !regexp.MustCompile(`ownership`).MatchString(err.Error()) {
		t.Fatalf("MarkSent(old claim) error = %v, want ownership loss", err)
	}
}
