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
	claimQuery  = `SELECT event_id, slot_id, user_id, cache_ver, trace_id, source_device_id, payload, retry_count, available_at\s+FROM ` + "`outbox_event_01`" + `\s+WHERE \(status = \? AND available_at <= \?\)\s+OR \(status = \? AND available_at <= \?\)\s+ORDER BY available_at ASC, event_id ASC\s+LIMIT \? FOR UPDATE SKIP LOCKED`
	claimUpdate = `UPDATE ` + "`outbox_event_01`" + `\s+SET status = \?, available_at = \?\s+WHERE event_id IN \(\?\) AND status IN \(\?, \?\)`
	markSent    = `UPDATE ` + "`outbox_event_01`" + `\s+SET status = \?, published_at = \?, last_error_code = NULL\s+WHERE event_id = \? AND status = \?`
	markFailed  = `UPDATE ` + "`outbox_event_01`" + `\s+SET status = \?, retry_count = \?, available_at = \?, last_error_code = \?, published_at = NULL\s+WHERE event_id = \? AND status = \?`
)

func TestOutboxClaimLocksEligibleEventsAndCommitsLeaseBeforeReturning(t *testing.T) {
	db, mock := newMockDB(t)
	now := time.Date(2026, 8, 27, 1, 2, 3, 0, time.UTC)
	leaseUntil := now.Add(30 * time.Second)
	eventID := []byte{0x01, 0x9a, 0x12, 0x34, 0x56, 0x78, 0x7a, 0xbc, 0x8d, 0xef, 0, 1, 2, 3, 4, 5}
	traceID := []byte{0x01, 0x9a, 0x12, 0x34, 0x56, 0x79, 0x7a, 0xbc, 0x8d, 0xef, 0, 1, 2, 3, 4, 6}
	deviceID := mustUUIDBytes(t, uploadDeviceID)
	payload := `{"cache_version":"9","changes":[{"book_id":"7","type":"ADD"}]}`

	mock.ExpectBegin()
	mock.ExpectQuery(claimQuery).
		WithArgs(uint8(0), now, uint8(1), now, 10).
		WillReturnRows(sqlmock.NewRows([]string{
			"event_id", "slot_id", "user_id", "cache_ver", "trace_id", "source_device_id", "payload", "retry_count", "available_at",
		}).AddRow(eventID, uint16(17), uint64(9), uint64(9), traceID, deviceID, payload, uint16(2), now.Add(-time.Second))).
		RowsWillBeClosed()
	mock.ExpectExec(claimUpdate).
		WithArgs(uint8(1), leaseUntil, eventID, uint8(0), uint8(1)).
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
	if string(got.EventID[:]) != string(eventID) || got.SlotID != 17 || got.UserID != 9 || got.CacheVersion != 9 || string(got.TraceID[:]) != string(traceID) || string(got.SourceDeviceID[:]) != string(deviceID) || string(got.Payload) != payload || got.RetryCount != 2 {
		t.Fatalf("Claim() event = %#v, want fully materialized event", got)
	}
}

func TestOutboxClaimCommitsEmptySelectionWithoutUpdate(t *testing.T) {
	db, mock := newMockDB(t)
	now := time.Date(2026, 8, 27, 1, 2, 3, 0, time.UTC)
	mock.ExpectBegin()
	mock.ExpectQuery(claimQuery).
		WithArgs(uint8(0), now, uint8(1), now, 5).
		WillReturnRows(sqlmock.NewRows([]string{
			"event_id", "slot_id", "user_id", "cache_ver", "trace_id", "source_device_id", "payload", "retry_count", "available_at",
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
		WithArgs(uint8(0), now, uint8(1), now, 1).
		WillReturnRows(sqlmock.NewRows([]string{
			"event_id", "slot_id", "user_id", "cache_ver", "trace_id", "source_device_id", "payload", "retry_count", "available_at",
		}).AddRow(eventID, uint16(17), uint64(9), uint64(9), eventID, mustUUIDBytes(t, uploadDeviceID), `{}`, uint16(0), now)).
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
	mock.ExpectExec(markSent).
		WithArgs(uint8(2), publishedAt, eventID[:], uint8(1)).
		WillReturnResult(sqlmock.NewResult(0, 1))

	if err := mysqlstore.NewRepository().MarkSent(context.Background(), uploadRoute(db), eventID, publishedAt); err != nil {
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
			availableAt := time.Date(2026, 8, 27, 1, 3, 3, 0, time.UTC)
			mock.ExpectExec(markFailed).
				WithArgs(tt.status, uint16(3), availableAt, "BROKER_UNAVAILABLE", eventID[:], uint8(1)).
				WillReturnResult(sqlmock.NewResult(0, 1))

			err := mysqlstore.NewRepository().MarkFailed(context.Background(), uploadRoute(db), eventID, 3, availableAt, "BROKER_UNAVAILABLE", tt.dead)
			if err != nil {
				t.Fatalf("MarkFailed() error = %v", err)
			}
		})
	}
}

func TestOutboxMarkFailedRejectsRawErrorWithoutDatabaseWrite(t *testing.T) {
	db, _ := newMockDB(t)
	eventID := domain.UUID{1}
	err := mysqlstore.NewRepository().MarkFailed(context.Background(), uploadRoute(db), eventID, 3, time.Now(), "dial tcp kafka.internal:9092", false)
	if err == nil || !regexp.MustCompile(`stable error code`).MatchString(err.Error()) {
		t.Fatalf("MarkFailed() error = %v, want stable-category validation", err)
	}
}
