//go:build integration

package integration_test

import (
	"context"
	"regexp"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/snailGoing/CloudBook/internal/routing"
)

func TestCleanupUserRowsRetriesProcessingOutboxThenDeletesAtomically(t *testing.T) {
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatalf("sqlmock.New() error = %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })
	route := routing.Route{Writer: db, SlotID: 17, StateTable: "user_book_state_042", OutboxTable: "outbox_event_01"}
	const userID = uint64(9)
	lockQuery := regexp.QuoteMeta("SELECT status FROM `outbox_event_01` WHERE slot_id=? AND user_id=? FOR UPDATE")

	mock.ExpectBegin()
	mock.ExpectQuery(lockQuery).
		WithArgs(uint16(17), userID).
		WillReturnRows(sqlmock.NewRows([]string{"status"}).AddRow(uint8(1)))
	mock.ExpectRollback()
	mock.ExpectBegin()
	mock.ExpectQuery(lockQuery).
		WithArgs(uint16(17), userID).
		WillReturnRows(sqlmock.NewRows([]string{"status"}).AddRow(uint8(2)))
	mock.ExpectExec(regexp.QuoteMeta("DELETE FROM `outbox_event_01` WHERE slot_id=? AND user_id=?")).
		WithArgs(uint16(17), userID).WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectExec(regexp.QuoteMeta("DELETE FROM `user_book_state_042` WHERE slot_id=? AND user_id=?")).
		WithArgs(uint16(17), userID).WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectExec(regexp.QuoteMeta("DELETE FROM user_sync_clock WHERE slot_id=? AND user_id=?")).
		WithArgs(uint16(17), userID).WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectCommit()

	if err := cleanupUserRows(context.Background(), route, userID, 2, 0); err != nil {
		t.Fatalf("cleanupUserRows() error = %v", err)
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatalf("SQL expectations: %v", err)
	}
}
