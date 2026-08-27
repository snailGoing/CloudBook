package mysql_test

import (
	"context"
	"database/sql"
	"errors"
	"math"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/snailGoing/CloudBook/internal/domain"
	"github.com/snailGoing/CloudBook/internal/routing"
	mysql "github.com/snailGoing/CloudBook/internal/storage/mysql"
)

const (
	clockQuery      = `SELECT current_cache_ver, min_retained_cache_ver\s+FROM ` + "`user_sync_clock`" + `\s+WHERE slot_id = \? AND user_id = \?`
	stateColumns    = `book_id, book_name, author, cover_uri, shelf_status, added_at, removed_at, last_read_at, chapter_id, chapter_order, content_version, anchor_id, anchor_offset, percent_bp, last_op_type, last_changed_at_ms, last_device_id, last_change_ver`
	fullStateQuery  = `SELECT ` + stateColumns + `\s+FROM ` + "`user_book_state_042`" + `\s+WHERE slot_id = \? AND user_id = \? AND shelf_status = \?\s+ORDER BY last_changed_at_ms DESC, book_id ASC`
	deltaStateQuery = `SELECT ` + stateColumns + `\s+FROM ` + "`user_book_state_042`" + `\s+WHERE slot_id = \? AND user_id = \? AND last_change_ver > \? AND last_change_ver <= \?\s+ORDER BY last_changed_at_ms DESC, book_id ASC`
)

func TestLoadPullUsesOneRepeatableReadSnapshot(t *testing.T) {
	db, mock := newMockDB(t)
	mock.ExpectBegin()
	mock.ExpectQuery(clockQuery).
		WithArgs(uint16(17), uint64(9)).
		WillReturnRows(clockRows(4, 1))
	mock.ExpectQuery(deltaStateQuery).
		WithArgs(uint16(17), uint64(9), uint64(2), uint64(4)).
		WillReturnRows(bookStateRows()).
		RowsWillBeClosed()
	mock.ExpectCommit()

	got, err := mysql.NewRepository().LoadPull(context.Background(), testRouteWithWriter(db), 9, ptr(uint64(2)))
	if err != nil {
		t.Fatalf("LoadPull() error = %v", err)
	}
	if got.Mode != domain.SyncDelta {
		t.Fatalf("LoadPull() mode = %q, want %q", got.Mode, domain.SyncDelta)
	}
	if got.TargetVersion != 4 {
		t.Fatalf("LoadPull() target version = %d, want 4", got.TargetVersion)
	}
	if len(got.States) != 1 || got.States[0].BookID != 7 {
		t.Fatalf("LoadPull() states = %#v, want one book 7", got.States)
	}
}

func TestLoadPullMissingVersionReturnsFullProjection(t *testing.T) {
	testLoadPullFull(t, nil, 4, 1)
}

func TestLoadPullZeroVersionReturnsFullProjectionWhenTargetIsNonZero(t *testing.T) {
	testLoadPullFull(t, ptr(uint64(0)), 4, 1)
}

func TestLoadPullFutureVersionReturnsFullProjection(t *testing.T) {
	testLoadPullFull(t, ptr(uint64(5)), 4, 1)
}

func TestLoadPullExpiredVersionReturnsFullProjection(t *testing.T) {
	testLoadPullFull(t, ptr(uint64(1)), 4, 2)
}

func TestLoadPullEqualVersionReturnsEmptyDeltaIncludingZero(t *testing.T) {
	for _, target := range []uint64{0, 4} {
		t.Run("target_"+string(rune('0'+target)), func(t *testing.T) {
			db, mock := newMockDB(t)
			mock.ExpectBegin()
			mock.ExpectQuery(clockQuery).
				WithArgs(uint16(17), uint64(9)).
				WillReturnRows(clockRows(target, 0))
			mock.ExpectCommit()

			got, err := mysql.NewRepository().LoadPull(context.Background(), testRouteWithWriter(db), 9, ptr(target))
			if err != nil {
				t.Fatalf("LoadPull() error = %v", err)
			}
			if got.Mode != domain.SyncDelta || got.TargetVersion != target || len(got.States) != 0 {
				t.Fatalf("LoadPull() = %#v, want empty delta at version %d", got, target)
			}
		})
	}
}

func TestLoadPullFullProjectionExcludesTombstonesAndMaterializesState(t *testing.T) {
	db, mock := newMockDB(t)
	mock.ExpectBegin()
	mock.ExpectQuery(clockQuery).
		WithArgs(uint16(17), uint64(9)).
		WillReturnRows(clockRows(4, 1))
	mock.ExpectQuery(fullStateQuery).
		WithArgs(uint16(17), uint64(9), uint8(1)).
		WillReturnRows(bookStateRows()).
		RowsWillBeClosed()
	mock.ExpectCommit()

	got, err := mysql.NewRepository().LoadPull(context.Background(), testRouteWithWriter(db), 9, nil)
	if err != nil {
		t.Fatalf("LoadPull() error = %v", err)
	}
	if got.Mode != domain.SyncFull || got.TargetVersion != 4 {
		t.Fatalf("LoadPull() = %#v, want full projection at version 4", got)
	}
	if len(got.States) != 1 {
		t.Fatalf("LoadPull() state count = %d, want 1", len(got.States))
	}
	state := got.States[0]
	if state.BookID != 7 || !state.OnShelf || !state.HasProgress || state.LastOpType != domain.UpdateProgress || state.LastDeviceID != "00112233-4455-6677-8899-aabbccddeeff" {
		t.Fatalf("LoadPull() state = %#v, want materialized book state", state)
	}
}

func TestLoadPullScansMaximumUnsignedNullableStateValues(t *testing.T) {
	db, mock := newMockDB(t)
	rows := sqlmock.NewRows([]string{
		"book_id", "book_name", "author", "cover_uri", "shelf_status", "added_at", "removed_at", "last_read_at",
		"chapter_id", "chapter_order", "content_version", "anchor_id", "anchor_offset", "percent_bp", "last_op_type",
		"last_changed_at_ms", "last_device_id", "last_change_ver",
	}).AddRow(
		uint64(7), "Book", "Author", nil, uint8(1), nil, nil, time.UnixMilli(300),
		[]byte("18446744073709551615"), []byte("4294967295"), []byte("18446744073709551615"), "anchor", []byte("4294967295"), uint16(10_000), uint8(3), int64(400),
		mustUUIDBytes(t, "00112233-4455-6677-8899-aabbccddeeff"), uint64(4),
	)
	mock.ExpectBegin()
	mock.ExpectQuery(clockQuery).WithArgs(uint16(17), uint64(9)).WillReturnRows(clockRows(4, 1))
	mock.ExpectQuery(fullStateQuery).
		WithArgs(uint16(17), uint64(9), uint8(1)).
		WillReturnRows(rows).
		RowsWillBeClosed()
	mock.ExpectCommit()

	got, err := mysql.NewRepository().LoadPull(context.Background(), testRouteWithWriter(db), 9, nil)
	if err != nil {
		t.Fatalf("LoadPull() error = %v", err)
	}
	if len(got.States) != 1 {
		t.Fatalf("LoadPull() states = %#v, want one state", got.States)
	}
	state := got.States[0]
	if !state.HasProgress || state.ChapterID != math.MaxUint64 || state.ContentVersion != math.MaxUint64 || state.ChapterOrder != math.MaxUint32 || state.AnchorOffset != math.MaxUint32 {
		t.Fatalf("LoadPull() unsigned state = %#v, want maximum v7 unsigned values", state)
	}
}

func TestLoadPullRejectsUint32ProgressFieldsAboveRange(t *testing.T) {
	tests := []struct {
		name         string
		chapterOrder []byte
		anchorOffset []byte
		wantError    string
	}{
		{name: "chapter order", chapterOrder: []byte("4294967296"), anchorOffset: []byte("14"), wantError: "chapter order"},
		{name: "anchor offset", chapterOrder: []byte("12"), anchorOffset: []byte("4294967296"), wantError: "anchor offset"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			db, mock := newMockDB(t)
			rows := sqlmock.NewRows([]string{
				"book_id", "book_name", "author", "cover_uri", "shelf_status", "added_at", "removed_at", "last_read_at",
				"chapter_id", "chapter_order", "content_version", "anchor_id", "anchor_offset", "percent_bp", "last_op_type",
				"last_changed_at_ms", "last_device_id", "last_change_ver",
			}).AddRow(
				uint64(7), "Book", "Author", nil, uint8(1), nil, nil, nil,
				[]byte("11"), tt.chapterOrder, []byte("13"), "anchor", tt.anchorOffset, uint16(1_500), uint8(3), int64(400),
				mustUUIDBytes(t, "00112233-4455-6677-8899-aabbccddeeff"), uint64(4),
			)
			mock.ExpectBegin()
			mock.ExpectQuery(clockQuery).WithArgs(uint16(17), uint64(9)).WillReturnRows(clockRows(4, 1))
			mock.ExpectQuery(fullStateQuery).
				WithArgs(uint16(17), uint64(9), uint8(1)).
				WillReturnRows(rows).
				RowsWillBeClosed()
			mock.ExpectRollback()

			_, err := mysql.NewRepository().LoadPull(context.Background(), testRouteWithWriter(db), 9, nil)
			if err == nil || !strings.Contains(err.Error(), tt.wantError) {
				t.Fatalf("LoadPull() error = %v, want %q range failure", err, tt.wantError)
			}
		})
	}
}

func TestLoadPullRowFailureRollsBackWithoutPartialProjection(t *testing.T) {
	db, mock := newMockDB(t)
	rows := bookStateRows().AddRow(8, "Next", "Author", nil, 1, nil, nil, nil, nil, nil, nil, nil, nil, 0, 1, 101, []byte{0, 1}, 4)
	rows.RowError(1, errors.New("row failure"))
	mock.ExpectBegin()
	mock.ExpectQuery(clockQuery).WithArgs(uint16(17), uint64(9)).WillReturnRows(clockRows(4, 1))
	mock.ExpectQuery(deltaStateQuery).
		WithArgs(uint16(17), uint64(9), uint64(2), uint64(4)).
		WillReturnRows(rows).
		RowsWillBeClosed()
	mock.ExpectRollback()

	got, err := mysql.NewRepository().LoadPull(context.Background(), testRouteWithWriter(db), 9, ptr(uint64(2)))
	if err == nil {
		t.Fatal("LoadPull() error = nil, want row failure")
	}
	if got.Mode != "" || got.TargetVersion != 0 || got.States != nil {
		t.Fatalf("LoadPull() projection = %#v, want no partial projection", got)
	}
}

func TestLoadPullCommitFailureReturnsNoProjection(t *testing.T) {
	db, mock := newMockDB(t)
	mock.ExpectBegin()
	mock.ExpectQuery(clockQuery).WithArgs(uint16(17), uint64(9)).WillReturnRows(clockRows(4, 1))
	mock.ExpectQuery(deltaStateQuery).
		WithArgs(uint16(17), uint64(9), uint64(2), uint64(4)).
		WillReturnRows(bookStateRows()).
		RowsWillBeClosed()
	mock.ExpectCommit().WillReturnError(errors.New("commit failure"))

	got, err := mysql.NewRepository().LoadPull(context.Background(), testRouteWithWriter(db), 9, ptr(uint64(2)))
	if err == nil {
		t.Fatal("LoadPull() error = nil, want commit failure")
	}
	if got.Mode != "" || got.TargetVersion != 0 || got.States != nil {
		t.Fatalf("LoadPull() projection = %#v, want no projection after commit failure", got)
	}
}

func TestEnsureAccountInitializesZeroVersionClock(t *testing.T) {
	db, mock := newMockDB(t)
	mock.ExpectExec(regexp.QuoteMeta(`INSERT IGNORE INTO user_sync_clock
		(slot_id,user_id,current_cache_ver,min_retained_cache_ver,updated_at)
		VALUES (?,?,0,0,NOW(3))`)).
		WithArgs(uint16(17), uint64(9)).
		WillReturnResult(sqlmock.NewResult(0, 1))

	err := mysql.NewRepository().EnsureAccount(context.Background(), testRouteWithWriter(db), 9)
	if err != nil {
		t.Fatalf("EnsureAccount() error = %v", err)
	}
}

func testLoadPullFull(t *testing.T, version *uint64, current, minRetained uint64) {
	t.Helper()
	db, mock := newMockDB(t)
	mock.ExpectBegin()
	mock.ExpectQuery(clockQuery).
		WithArgs(uint16(17), uint64(9)).
		WillReturnRows(clockRows(current, minRetained))
	mock.ExpectQuery(fullStateQuery).
		WithArgs(uint16(17), uint64(9), uint8(1)).
		WillReturnRows(bookStateRows()).
		RowsWillBeClosed()
	mock.ExpectCommit()

	got, err := mysql.NewRepository().LoadPull(context.Background(), testRouteWithWriter(db), 9, version)
	if err != nil {
		t.Fatalf("LoadPull() error = %v", err)
	}
	if got.Mode != domain.SyncFull || got.TargetVersion != current || len(got.States) != 1 {
		t.Fatalf("LoadPull() = %#v, want full projection at version %d", got, current)
	}
}

func newMockDB(t *testing.T) (*sql.DB, sqlmock.Sqlmock) {
	t.Helper()
	db, mock, err := sqlmock.New(sqlmock.QueryMatcherOption(sqlmock.QueryMatcherRegexp))
	if err != nil {
		t.Fatalf("sqlmock.New() error = %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })
	t.Cleanup(func() {
		if err := mock.ExpectationsWereMet(); err != nil {
			t.Error(err)
		}
	})
	return db, mock
}

func testRouteWithWriter(db *sql.DB) routing.Route {
	return routing.Route{Writer: db, SlotID: 17, StateTable: "user_book_state_042"}
}

func clockRows(current, minRetained uint64) *sqlmock.Rows {
	return sqlmock.NewRows([]string{"current_cache_ver", "min_retained_cache_ver"}).AddRow(current, minRetained)
}

func bookStateRows() *sqlmock.Rows {
	return sqlmock.NewRows([]string{
		"book_id", "book_name", "author", "cover_uri", "shelf_status", "added_at", "removed_at", "last_read_at",
		"chapter_id", "chapter_order", "content_version", "anchor_id", "anchor_offset", "percent_bp", "last_op_type",
		"last_changed_at_ms", "last_device_id", "last_change_ver",
	}).AddRow(
		uint64(7), "Book", "Author", "https://example.test/cover", uint8(1), time.UnixMilli(100), nil, time.UnixMilli(300),
		uint64(11), uint32(12), uint64(13), "anchor", uint32(14), uint16(1500), uint8(3), int64(400),
		[]byte{0x00, 0x11, 0x22, 0x33, 0x44, 0x55, 0x66, 0x77, 0x88, 0x99, 0xaa, 0xbb, 0xcc, 0xdd, 0xee, 0xff}, uint64(4),
	)
}

func ptr(value uint64) *uint64 { return &value }
