package mysql

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"sort"
	"strconv"
	"strings"
	"time"

	mysqldriver "github.com/go-sql-driver/mysql"
	"github.com/snailGoing/CloudBook/internal/domain"
	"github.com/snailGoing/CloudBook/internal/routing"
)

const stateUpsertChunkSize = 50

// Upload atomically merges a normalized upload, advances the account clock,
// and records one Outbox event when durable state changes.
func (r *Repository) Upload(ctx context.Context, route routing.Route, userID uint64, upload domain.NormalizedUpload) (domain.UploadOutcome, error) {
	if err := validateUploadRoute(route); err != nil {
		return domain.UploadOutcome{}, err
	}
	started := time.Now()
	defer r.observeTransaction("upload", started)
	tx, err := route.Writer.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return domain.UploadOutcome{}, fmt.Errorf("begin upload transaction: %w", err)
	}
	committed := false
	defer func() {
		if !committed {
			_ = tx.Rollback()
		}
	}()

	currentVersion, err := lockVersionNowait(ctx, tx, route.SlotID, userID)
	if err != nil {
		return domain.UploadOutcome{}, mapVersionLockError(err)
	}
	if currentVersion != upload.CacheVersion {
		return domain.UploadOutcome{}, domain.ErrCacheVersionStale
	}

	bookIDs := distinctUploadBookIDs(upload.Items)
	current, err := readUploadStates(ctx, tx, route, userID, bookIDs)
	if err != nil {
		return domain.UploadOutcome{}, err
	}
	merged := domain.MergeBatch(current, upload)
	if len(merged.Changed) == 0 {
		if err := tx.Commit(); err != nil {
			r.observeCommitUnknown("upload")
			return domain.UploadOutcome{}, fmt.Errorf("%w: %v", domain.ErrCommitUnknown, err)
		}
		committed = true
		return domain.UploadOutcome{CacheVersion: currentVersion, ChangedStates: 0, Results: merged.Results}, nil
	}
	if currentVersion == math.MaxUint64 {
		return domain.UploadOutcome{}, fmt.Errorf("upload cache version overflow")
	}

	nextVersion := currentVersion + 1
	sort.Slice(merged.Changed, func(i, j int) bool { return merged.Changed[i].BookID < merged.Changed[j].BookID })
	for index := range merged.Changed {
		merged.Changed[index].LastChangeVersion = nextVersion
	}
	for start := 0; start < len(merged.Changed); start += stateUpsertChunkSize {
		end := start + stateUpsertChunkSize
		if end > len(merged.Changed) {
			end = len(merged.Changed)
		}
		if err := upsertBookStates(ctx, tx, route, userID, merged.Changed[start:end]); err != nil {
			return domain.UploadOutcome{}, err
		}
	}

	result, err := tx.ExecContext(ctx, `UPDATE `+quoteIdentifier("user_sync_clock")+`
		SET current_cache_ver = ?, updated_at = UTC_TIMESTAMP(3)
		WHERE slot_id = ? AND user_id = ? AND current_cache_ver = ?`, nextVersion, route.SlotID, userID, currentVersion)
	if err != nil {
		return domain.UploadOutcome{}, fmt.Errorf("advance upload clock: %w", err)
	}
	affected, err := result.RowsAffected()
	if err != nil {
		return domain.UploadOutcome{}, fmt.Errorf("inspect upload clock update: %w", err)
	}
	if affected != 1 {
		return domain.UploadOutcome{}, fmt.Errorf("advance upload clock: affected %d rows, want 1", affected)
	}

	if err := insertOutboxEvent(ctx, tx, route, userID, nextVersion, upload, merged.Changed); err != nil {
		return domain.UploadOutcome{}, err
	}
	if err := tx.Commit(); err != nil {
		r.observeCommitUnknown("upload")
		return domain.UploadOutcome{}, fmt.Errorf("%w: %v", domain.ErrCommitUnknown, err)
	}
	committed = true
	return domain.UploadOutcome{CacheVersion: nextVersion, ChangedStates: len(merged.Changed), Results: merged.Results}, nil
}

func validateUploadRoute(route routing.Route) error {
	if route.Writer == nil {
		return fmt.Errorf("upload: nil writer")
	}
	if !isGeneratedTable(route.StateTable, "user_book_state", 128, 3) {
		return fmt.Errorf("upload: invalid state table %q", route.StateTable)
	}
	if !isGeneratedTable(route.OutboxTable, "outbox_event", 4, 2) {
		return fmt.Errorf("upload: invalid Outbox table %q", route.OutboxTable)
	}
	return nil
}

func lockVersionNowait(ctx context.Context, tx *sql.Tx, slotID uint16, userID uint64) (uint64, error) {
	var version uint64
	err := tx.QueryRowContext(ctx, `SELECT current_cache_ver
		FROM `+quoteIdentifier("user_sync_clock")+`
		WHERE slot_id = ? AND user_id = ?
		FOR UPDATE NOWAIT`, slotID, userID).Scan(&version)
	if err != nil {
		return 0, fmt.Errorf("lock upload clock: %w", err)
	}
	return version, nil
}

func mapVersionLockError(err error) error {
	var mysqlErr *mysqldriver.MySQLError
	if errors.As(err, &mysqlErr) && (mysqlErr.Number == 3572 || mysqlErr.Number == 1205 || mysqlErr.Number == 1213) {
		return domain.ErrSyncBusy
	}
	return err
}

func distinctUploadBookIDs(items []domain.NormalizedItem) []uint64 {
	seen := make(map[uint64]struct{}, len(items))
	for _, item := range items {
		seen[item.BookID] = struct{}{}
	}
	ids := make([]uint64, 0, len(seen))
	for bookID := range seen {
		ids = append(ids, bookID)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	return ids
}

func readUploadStates(ctx context.Context, tx *sql.Tx, route routing.Route, userID uint64, bookIDs []uint64) (map[uint64]domain.BookState, error) {
	current := make(map[uint64]domain.BookState, len(bookIDs))
	if len(bookIDs) == 0 {
		return current, nil
	}
	const columns = `book_id, book_name, author, cover_uri, shelf_status, added_at, removed_at, last_read_at,
		chapter_id, chapter_order, content_version, anchor_id, anchor_offset, percent_bp, last_op_type,
		last_changed_at_ms, last_device_id, last_change_ver`
	query := `SELECT ` + columns + `
		FROM ` + quoteIdentifier(route.StateTable) + `
		WHERE slot_id = ? AND user_id = ? AND book_id IN (` + bindMarkers(len(bookIDs)) + `)
		ORDER BY book_id ASC`
	args := make([]any, 0, len(bookIDs)+2)
	args = append(args, route.SlotID, userID)
	for _, bookID := range bookIDs {
		args = append(args, bookID)
	}
	rows, err := tx.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("read upload states: %w", err)
	}
	states, err := materializeBookStates(rows)
	if err != nil {
		return nil, fmt.Errorf("materialize upload states: %w", err)
	}
	for _, state := range states {
		current[state.BookID] = state
	}
	return current, nil
}

func upsertBookStates(ctx context.Context, tx *sql.Tx, route routing.Route, userID uint64, states []domain.BookState) error {
	const columns = `slot_id,user_id,book_id,book_name,author,cover_uri,shelf_status,added_at,removed_at,last_read_at,chapter_id,chapter_order,content_version,anchor_id,anchor_offset,percent_bp,last_op_type,last_changed_at_ms,last_device_id,last_change_ver,updated_at`
	const update = `book_name=VALUES(book_name),author=VALUES(author),cover_uri=VALUES(cover_uri),shelf_status=VALUES(shelf_status),added_at=VALUES(added_at),removed_at=VALUES(removed_at),last_read_at=VALUES(last_read_at),chapter_id=VALUES(chapter_id),chapter_order=VALUES(chapter_order),content_version=VALUES(content_version),anchor_id=VALUES(anchor_id),anchor_offset=VALUES(anchor_offset),percent_bp=VALUES(percent_bp),last_op_type=VALUES(last_op_type),last_changed_at_ms=VALUES(last_changed_at_ms),last_device_id=VALUES(last_device_id),last_change_ver=VALUES(last_change_ver),updated_at=VALUES(updated_at)`
	values := make([]string, len(states))
	args := make([]any, 0, len(states)*20)
	for index, state := range states {
		values[index] = `(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,UTC_TIMESTAMP(3))`
		stateArgs, err := bookStateArgs(route.SlotID, userID, state)
		if err != nil {
			return err
		}
		args = append(args, stateArgs...)
	}
	query := `INSERT INTO ` + quoteIdentifier(route.StateTable) + ` (` + columns + `) VALUES ` + strings.Join(values, ",") + ` ON DUPLICATE KEY UPDATE ` + update
	if _, err := tx.ExecContext(ctx, query, args...); err != nil {
		return fmt.Errorf("upsert upload states: %w", err)
	}
	return nil
}

func bookStateArgs(slotID uint16, userID uint64, state domain.BookState) ([]any, error) {
	deviceID, err := parseUUID(state.LastDeviceID)
	if err != nil {
		return nil, fmt.Errorf("encode state device ID: %w", err)
	}
	var coverURI any
	if state.CoverURI != "" {
		coverURI = state.CoverURI
	}
	var chapterID, chapterOrder, contentVersion, anchorID, anchorOffset any
	if state.HasProgress {
		chapterID = state.ChapterID
		chapterOrder = state.ChapterOrder
		contentVersion = state.ContentVersion
		anchorID = state.AnchorID
		anchorOffset = state.AnchorOffset
	}
	return []any{
		slotID, userID, state.BookID, state.BookName, state.Author, coverURI, boolByte(state.OnShelf), nullableMillis(state.AddedAtMS), nullableMillis(state.RemovedAtMS), nullableMillis(state.LastReadAtMS),
		chapterID, chapterOrder, contentVersion, anchorID, anchorOffset, state.PercentBP, operationCode(state.LastOpType), state.LastChangedAtMS, deviceID[:], state.LastChangeVersion,
	}, nil
}

func insertOutboxEvent(ctx context.Context, tx *sql.Tx, route routing.Route, userID, cacheVersion uint64, upload domain.NormalizedUpload, changed []domain.BookState) error {
	eventTime := time.UnixMilli(upload.ReceivedAtMS).UTC()
	if upload.ReceivedAtMS <= 0 {
		eventTime = time.Now().UTC()
	}
	eventID, err := newUUIDv7(eventTime)
	if err != nil {
		return fmt.Errorf("generate Outbox event ID: %w", err)
	}
	deviceID, err := parseUUID(upload.DeviceID)
	if err != nil {
		return fmt.Errorf("encode Outbox device ID: %w", err)
	}
	payload, err := redactedChangePayload(cacheVersion, changed)
	if err != nil {
		return fmt.Errorf("encode Outbox payload: %w", err)
	}
	result, err := tx.ExecContext(ctx, `INSERT INTO `+quoteIdentifier(route.OutboxTable)+`
		(event_id, slot_id, user_id, cache_ver, trace_id, source_device_id, payload, status, retry_count, available_at, created_at)
		VALUES (?,?,?,?,?,?,?,?,?,?,?)`,
		eventID[:], route.SlotID, userID, cacheVersion, eventID[:], deviceID[:], string(payload), outboxPending, uint16(0), eventTime, eventTime,
	)
	if err != nil {
		return fmt.Errorf("insert Outbox event: %w", err)
	}
	affected, err := result.RowsAffected()
	if err != nil {
		return fmt.Errorf("inspect Outbox insert: %w", err)
	}
	if affected != 1 {
		return fmt.Errorf("insert Outbox event: affected %d rows, want 1", affected)
	}
	return nil
}

func redactedChangePayload(cacheVersion uint64, states []domain.BookState) ([]byte, error) {
	type change struct {
		BookID string               `json:"book_id"`
		Type   domain.OperationType `json:"type"`
	}
	payload := struct {
		CacheVersion string   `json:"cache_version"`
		Changes      []change `json:"changes"`
	}{CacheVersion: strconv.FormatUint(cacheVersion, 10), Changes: make([]change, 0, len(states))}
	for _, state := range states {
		payload.Changes = append(payload.Changes, change{BookID: strconv.FormatUint(state.BookID, 10), Type: state.LastOpType})
	}
	return json.Marshal(payload)
}

func newUUIDv7(now time.Time) (domain.UUID, error) {
	var id domain.UUID
	if _, err := rand.Read(id[:]); err != nil {
		return domain.UUID{}, err
	}
	milliseconds := uint64(now.UnixMilli())
	var timestamp [8]byte
	binary.BigEndian.PutUint64(timestamp[:], milliseconds)
	copy(id[0:6], timestamp[2:8])
	id[6] = (id[6] & 0x0f) | 0x70
	id[8] = (id[8] & 0x3f) | 0x80
	return id, nil
}

func parseUUID(value string) (domain.UUID, error) {
	var id domain.UUID
	if len(value) != 36 || value[8] != '-' || value[13] != '-' || value[18] != '-' || value[23] != '-' {
		return id, fmt.Errorf("invalid UUID")
	}
	compact := strings.ReplaceAll(value, "-", "")
	decoded, err := hex.DecodeString(compact)
	if err != nil || len(decoded) != len(id) {
		return id, fmt.Errorf("invalid UUID")
	}
	copy(id[:], decoded)
	return id, nil
}

func bindMarkers(count int) string {
	return strings.TrimSuffix(strings.Repeat("?,", count), ",")
}

func nullableMillis(milliseconds int64) any {
	if milliseconds == 0 {
		return nil
	}
	return time.UnixMilli(milliseconds).UTC()
}

func boolByte(value bool) uint8 {
	if value {
		return 1
	}
	return 0
}

func operationCode(operation domain.OperationType) uint8 {
	switch operation {
	case domain.Add:
		return 1
	case domain.Remove:
		return 2
	case domain.UpdateProgress:
		return 3
	default:
		return 0
	}
}
