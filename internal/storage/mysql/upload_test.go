package mysql_test

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/DATA-DOG/go-sqlmock"
	mysqldriver "github.com/go-sql-driver/mysql"
	"github.com/snailGoing/CloudBook/internal/domain"
	"github.com/snailGoing/CloudBook/internal/routing"
	mysqlstore "github.com/snailGoing/CloudBook/internal/storage/mysql"
)

const (
	uploadDeviceID = "00112233-4455-4677-8899-aabbccddeeff"
	lockClockQuery = `SELECT current_cache_ver\s+FROM ` + "`user_sync_clock`" + `\s+WHERE slot_id = \? AND user_id = \?\s+FOR UPDATE NOWAIT`
	uploadReadBase = `SELECT ` + stateColumns + `\s+FROM ` + "`user_book_state_042`" + `\s+WHERE slot_id = \? AND user_id = \? AND book_id IN `
	clockCAS       = `UPDATE ` + "`user_sync_clock`" + `\s+SET current_cache_ver = \?, updated_at = UTC_TIMESTAMP\(3\)\s+WHERE slot_id = \? AND user_id = \? AND current_cache_ver = \?`
)

func TestUploadCommitsStateVersionAndOneRedactedOutbox(t *testing.T) {
	db, mock := newMockDB(t)
	upload := normalizedUploadAdd(8, 7, "Title", "Author", "https://secret.example/cover")
	capturedEventID := &uuidV7Capture{}
	mock.ExpectBegin()
	mock.ExpectQuery(lockClockQuery).
		WithArgs(uint16(17), uint64(9)).
		WillReturnRows(versionRows(8))
	mock.ExpectQuery(uploadReadBase+`\(\?\)\s+ORDER BY book_id ASC`).
		WithArgs(uint16(17), uint64(9), uint64(7)).
		WillReturnRows(emptyUploadStateRows()).
		RowsWillBeClosed()
	mock.ExpectExec(stateUpsertPattern(1)).
		WithArgs(expectedAddStateArgs(7, "Title", "Author", "https://secret.example/cover", 9)...).
		WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectExec(clockCAS).
		WithArgs(uint64(9), uint16(17), uint64(9), uint64(8)).
		WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectExec(outboxInsertPattern()).
		WithArgs(
			capturedEventID,
			uint16(17), uint64(9), uint64(9), capturedEventID,
			mustUUIDBytes(t, uploadDeviceID),
			`{"cache_version":"9","changes":[{"book_id":"7","type":"ADD"}]}`,
			uint8(0), uint16(0), time.UnixMilli(5_000).UTC(), time.UnixMilli(5_000).UTC(),
		).
		WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectCommit()

	got, err := mysqlstore.NewRepository().Upload(context.Background(), uploadRoute(db), 9, upload)
	if err != nil {
		t.Fatalf("Upload() error = %v", err)
	}
	if got.CacheVersion != 9 || len(got.Results) != 1 || got.Results[0].Status != domain.AppliedClientWins {
		t.Fatalf("Upload() = %#v, want applied result at version 9", got)
	}
}

func TestUploadRemovePersistsExactFullStateWhilePreservingHistory(t *testing.T) {
	db, mock := newMockDB(t)
	upload := normalizedUploadRemove(8, 7)
	capturedEventID := &uuidV7Capture{}
	mock.ExpectBegin()
	mock.ExpectQuery(lockClockQuery).
		WithArgs(uint16(17), uint64(9)).
		WillReturnRows(versionRows(8))
	mock.ExpectQuery(uploadReadBase+`\(\?\)\s+ORDER BY book_id ASC`).
		WithArgs(uint16(17), uint64(9), uint64(7)).
		WillReturnRows(bookStateRows()).
		RowsWillBeClosed()
	mock.ExpectExec(stateUpsertPattern(1)).
		WithArgs(
			uint16(17), uint64(9), uint64(7), "Book", "Author", "https://example.test/cover", uint8(0),
			time.UnixMilli(100).UTC(), time.UnixMilli(4_000).UTC(), time.UnixMilli(300).UTC(),
			uint64(11), uint32(12), uint64(13), "anchor", uint32(14), uint16(1_500), uint8(2), int64(4_000),
			mustUUIDBytes(t, uploadDeviceID), uint64(9),
		).
		WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectExec(clockCAS).
		WithArgs(uint64(9), uint16(17), uint64(9), uint64(8)).
		WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectExec(outboxInsertPattern()).
		WithArgs(
			capturedEventID,
			uint16(17), uint64(9), uint64(9), capturedEventID,
			mustUUIDBytes(t, uploadDeviceID),
			`{"cache_version":"9","changes":[{"book_id":"7","type":"REMOVE"}]}`,
			uint8(0), uint16(0), time.UnixMilli(5_000).UTC(), time.UnixMilli(5_000).UTC(),
		).
		WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectCommit()

	got, err := mysqlstore.NewRepository().Upload(context.Background(), uploadRoute(db), 9, upload)
	if err != nil {
		t.Fatalf("Upload() error = %v", err)
	}
	if got.CacheVersion != 9 || len(got.Results) != 1 || got.Results[0].Status != domain.AppliedClientWins {
		t.Fatalf("Upload() = %#v, want history-preserving REMOVE applied at version 9", got)
	}
}

func TestUploadMapsNowaitLockContentionToSyncBusy(t *testing.T) {
	db, mock := newMockDB(t)
	mock.ExpectBegin()
	mock.ExpectQuery(lockClockQuery).
		WithArgs(uint16(17), uint64(9)).
		WillReturnError(&mysqldriver.MySQLError{Number: 3572, Message: "statement aborted because lock was not immediately available"})
	mock.ExpectRollback()

	got, err := mysqlstore.NewRepository().Upload(context.Background(), uploadRoute(db), 9, normalizedUploadAdd(8, 7, "Title", "Author", ""))
	if !errors.Is(err, domain.ErrSyncBusy) {
		t.Fatalf("Upload() error = %v, want ErrSyncBusy", err)
	}
	if got.CacheVersion != 0 || got.Results != nil {
		t.Fatalf("Upload() = %#v, want empty outcome", got)
	}
}

func TestUploadRejectsStaleVersionBeforeReadingOrWritingState(t *testing.T) {
	db, mock := newMockDB(t)
	mock.ExpectBegin()
	mock.ExpectQuery(lockClockQuery).
		WithArgs(uint16(17), uint64(9)).
		WillReturnRows(versionRows(8))
	mock.ExpectRollback()

	got, err := mysqlstore.NewRepository().Upload(context.Background(), uploadRoute(db), 9, normalizedUploadAdd(7, 7, "Title", "Author", ""))
	if !errors.Is(err, domain.ErrCacheVersionStale) {
		t.Fatalf("Upload() error = %v, want ErrCacheVersionStale", err)
	}
	if got.CacheVersion != 0 || got.Results != nil {
		t.Fatalf("Upload() = %#v, want empty outcome", got)
	}
}

func TestUploadCommitsNoChangeWithoutStateClockOrOutboxWrites(t *testing.T) {
	db, mock := newMockDB(t)
	upload := normalizedUploadRemove(8, 7)
	mock.ExpectBegin()
	mock.ExpectQuery(lockClockQuery).WithArgs(uint16(17), uint64(9)).WillReturnRows(versionRows(8))
	mock.ExpectQuery(uploadReadBase+`\(\?\)\s+ORDER BY book_id ASC`).
		WithArgs(uint16(17), uint64(9), uint64(7)).
		WillReturnRows(emptyUploadStateRows()).
		RowsWillBeClosed()
	mock.ExpectCommit()

	got, err := mysqlstore.NewRepository().Upload(context.Background(), uploadRoute(db), 9, upload)
	if err != nil {
		t.Fatalf("Upload() error = %v", err)
	}
	if got.CacheVersion != 8 || len(got.Results) != 1 || got.Results[0].Status != domain.NoChange {
		t.Fatalf("Upload() = %#v, want no-change result at version 8", got)
	}
}

func TestUploadSortsAndChunksFiftyOneChangesIntoTwoCompleteUpserts(t *testing.T) {
	db, mock := newMockDB(t)
	upload := normalizedManyAdds(20, 51)
	upload.Items = append(upload.Items, domain.NormalizedItem{
		OriginalIndex:        51,
		OpID:                 "00000000-0000-4000-8000-000000000099",
		BookID:               51,
		Type:                 domain.Add,
		EffectiveChangedAtMS: 1_051,
		BookName:             "Title 51",
		Author:               "Author",
	})
	bookArgs := make([]driver.Value, 0, 53)
	bookArgs = append(bookArgs, uint16(17), uint64(9))
	for bookID := uint64(1); bookID <= 51; bookID++ {
		bookArgs = append(bookArgs, bookID)
	}
	firstArgs := make([]driver.Value, 0, 1_000)
	for bookID := uint64(1); bookID <= 50; bookID++ {
		firstArgs = append(firstArgs, expectedManyAddStateArgs(bookID, 21)...)
	}
	secondArgs := expectedManyAddStateArgs(51, 21)

	mock.ExpectBegin()
	mock.ExpectQuery(lockClockQuery).WithArgs(uint16(17), uint64(9)).WillReturnRows(versionRows(20))
	mock.ExpectQuery(uploadReadBase + placeholdersPattern(51) + `\s+ORDER BY book_id ASC`).
		WithArgs(bookArgs...).
		WillReturnRows(emptyUploadStateRows()).
		RowsWillBeClosed()
	mock.ExpectExec(stateUpsertPattern(50)).WithArgs(firstArgs...).WillReturnResult(sqlmock.NewResult(0, 50))
	mock.ExpectExec(stateUpsertPattern(1)).WithArgs(secondArgs...).WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectExec(clockCAS).
		WithArgs(uint64(21), uint16(17), uint64(9), uint64(20)).
		WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectExec(outboxInsertPattern()).WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectCommit()

	got, err := mysqlstore.NewRepository().Upload(context.Background(), uploadRoute(db), 9, upload)
	if err != nil {
		t.Fatalf("Upload() error = %v", err)
	}
	if got.CacheVersion != 21 || len(got.Results) != 52 {
		t.Fatalf("Upload() = %#v, want 52 applied items and 51 changed books at version 21", got)
	}
}

func TestUploadRollsBackWhenVersionCASAffectsNoRows(t *testing.T) {
	db, mock := newMockDB(t)
	expectChangedUploadThroughCAS(mock, 8, sqlmock.NewResult(0, 0))
	mock.ExpectRollback()

	_, err := mysqlstore.NewRepository().Upload(context.Background(), uploadRoute(db), 9, normalizedUploadAdd(8, 7, "Title", "Author", ""))
	if err == nil || errors.Is(err, domain.ErrCacheVersionStale) {
		t.Fatalf("Upload() error = %v, want internal clock CAS failure", err)
	}
}

func TestUploadRollsBackWhenOutboxInsertFails(t *testing.T) {
	db, mock := newMockDB(t)
	expectChangedUploadThroughCAS(mock, 8, sqlmock.NewResult(0, 1))
	mock.ExpectExec(outboxInsertPattern()).WillReturnError(errors.New("outbox unavailable"))
	mock.ExpectRollback()

	_, err := mysqlstore.NewRepository().Upload(context.Background(), uploadRoute(db), 9, normalizedUploadAdd(8, 7, "Title", "Author", ""))
	if err == nil {
		t.Fatal("Upload() error = nil, want Outbox insert failure")
	}
}

func TestUploadMapsCommitFailureToCommitUnknown(t *testing.T) {
	db, mock := newMockDB(t)
	observer := &recordingStorageObserver{}
	expectChangedUploadThroughCAS(mock, 8, sqlmock.NewResult(0, 1))
	mock.ExpectExec(outboxInsertPattern()).WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectCommit().WillReturnError(errors.New("connection lost during commit"))

	got, err := mysqlstore.NewRepository(mysqlstore.WithObserver(observer)).Upload(context.Background(), uploadRoute(db), 9, normalizedUploadAdd(8, 7, "Title", "Author", ""))
	if !errors.Is(err, domain.ErrCommitUnknown) {
		t.Fatalf("Upload() error = %v, want ErrCommitUnknown", err)
	}
	if got.CacheVersion != 0 || got.Results != nil {
		t.Fatalf("Upload() = %#v, want no success outcome", got)
	}
	if len(observer.transactions) != 1 || observer.transactions[0] != "upload" || len(observer.commitUnknown) != 1 || observer.commitUnknown[0] != "upload" {
		t.Fatalf("observer transactions/commit unknown = %v/%v, want one upload each", observer.transactions, observer.commitUnknown)
	}
}

type recordingStorageObserver struct {
	transactions  []string
	commitUnknown []string
}

func (observer *recordingStorageObserver) ObserveMySQLTransaction(operation string, _ time.Duration) {
	observer.transactions = append(observer.transactions, operation)
}

func (observer *recordingStorageObserver) ObserveCommitUnknown(operation string) {
	observer.commitUnknown = append(observer.commitUnknown, operation)
}

func expectChangedUploadThroughCAS(mock sqlmock.Sqlmock, current uint64, result driver.Result) {
	mock.ExpectBegin()
	mock.ExpectQuery(lockClockQuery).WithArgs(uint16(17), uint64(9)).WillReturnRows(versionRows(current))
	mock.ExpectQuery(uploadReadBase+`\(\?\)\s+ORDER BY book_id ASC`).
		WithArgs(uint16(17), uint64(9), uint64(7)).
		WillReturnRows(emptyUploadStateRows()).
		RowsWillBeClosed()
	mock.ExpectExec(stateUpsertPattern(1)).WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectExec(clockCAS).
		WithArgs(current+1, uint16(17), uint64(9), current).
		WillReturnResult(result)
}

func normalizedUploadAdd(cacheVersion, bookID uint64, title, author, cover string) domain.NormalizedUpload {
	return domain.NormalizedUpload{
		CacheVersion: cacheVersion,
		DeviceID:     uploadDeviceID,
		ReceivedAtMS: 5_000,
		Items: []domain.NormalizedItem{{
			OriginalIndex: 0, OpID: "00000000-0000-4000-8000-000000000001", BookID: bookID,
			Type: domain.Add, EffectiveChangedAtMS: 4_000, BookName: title, Author: author, CoverURI: cover,
		}},
	}
}

func normalizedUploadRemove(cacheVersion, bookID uint64) domain.NormalizedUpload {
	return domain.NormalizedUpload{
		CacheVersion: cacheVersion, DeviceID: uploadDeviceID, ReceivedAtMS: 5_000,
		Items: []domain.NormalizedItem{{
			OriginalIndex: 0, OpID: "00000000-0000-4000-8000-000000000001", BookID: bookID,
			Type: domain.Remove, EffectiveChangedAtMS: 4_000,
		}},
	}
}

func normalizedManyAdds(cacheVersion uint64, count int) domain.NormalizedUpload {
	items := make([]domain.NormalizedItem, 0, count)
	for bookID := count; bookID >= 1; bookID-- {
		items = append(items, domain.NormalizedItem{
			OriginalIndex: count - bookID,
			OpID:          fmt.Sprintf("00000000-0000-4000-8000-%012x", bookID),
			BookID:        uint64(bookID), Type: domain.Add, EffectiveChangedAtMS: int64(1_000 + bookID),
			BookName: fmt.Sprintf("Title %d", bookID), Author: "Author",
		})
	}
	return domain.NormalizedUpload{CacheVersion: cacheVersion, DeviceID: uploadDeviceID, ReceivedAtMS: 5_000, Items: items}
}

func expectedAddStateArgs(bookID uint64, title, author, cover string, version uint64) []driver.Value {
	var coverValue driver.Value
	if cover != "" {
		coverValue = cover
	}
	return []driver.Value{
		uint16(17), uint64(9), bookID, title, author, coverValue, uint8(1), time.UnixMilli(4_000).UTC(),
		nil, nil, nil, nil, nil, nil, nil, uint16(0), uint8(1), int64(4_000),
		mustUUIDBytesNoTest(uploadDeviceID), version,
	}
}

func expectedManyAddStateArgs(bookID, version uint64) []driver.Value {
	changedAt := int64(1_000 + bookID)
	return []driver.Value{
		uint16(17), uint64(9), bookID, fmt.Sprintf("Title %d", bookID), "Author", nil, uint8(1), time.UnixMilli(changedAt).UTC(),
		nil, nil, nil, nil, nil, nil, nil, uint16(0), uint8(1), changedAt,
		mustUUIDBytesNoTest(uploadDeviceID), version,
	}
}

func versionRows(version uint64) *sqlmock.Rows {
	return sqlmock.NewRows([]string{"current_cache_ver"}).AddRow(version)
}

func emptyUploadStateRows() *sqlmock.Rows {
	return sqlmock.NewRows(strings.Split(stateColumns, ", "))
}

func uploadRoute(db *sql.DB) routing.Route {
	return routing.Route{
		Writer: db, SlotID: 17,
		StateTable: "user_book_state_042", OutboxTable: "outbox_event_01",
	}
}

func stateUpsertPattern(rowCount int) string {
	const columns = `slot_id,user_id,book_id,book_name,author,cover_uri,shelf_status,added_at,removed_at,last_read_at,chapter_id,chapter_order,content_version,anchor_id,anchor_offset,percent_bp,last_op_type,last_changed_at_ms,last_device_id,last_change_ver,updated_at`
	const assignments = `book_name=VALUES(book_name),author=VALUES(author),cover_uri=VALUES(cover_uri),shelf_status=VALUES(shelf_status),added_at=VALUES(added_at),removed_at=VALUES(removed_at),last_read_at=VALUES(last_read_at),chapter_id=VALUES(chapter_id),chapter_order=VALUES(chapter_order),content_version=VALUES(content_version),anchor_id=VALUES(anchor_id),anchor_offset=VALUES(anchor_offset),percent_bp=VALUES(percent_bp),last_op_type=VALUES(last_op_type),last_changed_at_ms=VALUES(last_changed_at_ms),last_device_id=VALUES(last_device_id),last_change_ver=VALUES(last_change_ver),updated_at=VALUES(updated_at)`
	row := `(` + strings.TrimSuffix(strings.Repeat(`?,`, 20), `,`) + `,UTC_TIMESTAMP(3))`
	statement := `INSERT INTO ` + "`user_book_state_042`" + ` (` + columns + `) VALUES ` + strings.TrimSuffix(strings.Repeat(row+`,`, rowCount), `,`) + ` ON DUPLICATE KEY UPDATE ` + assignments
	return `^` + regexp.QuoteMeta(statement) + `$`
}

func placeholdersPattern(count int) string {
	return `\(` + strings.TrimSuffix(strings.Repeat(`\?,`, count), `,`) + `\)`
}

func outboxInsertPattern() string {
	return `INSERT INTO ` + "`outbox_event_01`" + `\s+\(event_id, slot_id, user_id, cache_ver, trace_id, source_device_id, payload, status, retry_count, available_at, created_at\)\s+VALUES \(\?,\?,\?,\?,\?,\?,\?,\?,\?,\?,\?\)`
}

type uuidV7Capture struct {
	value []byte
}

func (m *uuidV7Capture) Match(value driver.Value) bool {
	got, ok := value.([]byte)
	if !ok || len(got) != 16 || got[6]>>4 != 7 || got[8]>>6 != 2 {
		return false
	}
	if m.value == nil {
		m.value = append([]byte(nil), got...)
		return true
	}
	return string(m.value) == string(got)
}

func mustUUIDBytes(t *testing.T, value string) []byte {
	t.Helper()
	result := mustUUIDBytesNoTest(value)
	if len(result) != 16 {
		t.Fatalf("mustUUIDBytes(%q) length = %d", value, len(result))
	}
	return result
}

func mustUUIDBytesNoTest(value string) []byte {
	compact := strings.ReplaceAll(value, "-", "")
	result := make([]byte, 16)
	for index := 0; index < 16; index++ {
		_, _ = fmt.Sscanf(compact[index*2:index*2+2], "%02x", &result[index])
	}
	return result
}
