package mysql

import (
	"context"
	"database/sql"
	"encoding/hex"
	"fmt"
	"math"
	"strconv"
	"time"

	"github.com/snailGoing/CloudBook/internal/domain"
	"github.com/snailGoing/CloudBook/internal/routing"
)

// Repository is connectionless. The caller supplies the selected writer in
// routing.Route for each operation.
type Repository struct {
	observer Observer
}

// Observer receives storage timing and ambiguous-commit signals.
type Observer interface {
	ObserveMySQLTransaction(string, time.Duration)
	ObserveCommitUnknown(string)
}

// RepositoryOption configures a Repository.
type RepositoryOption func(*Repository)

// WithObserver attaches storage metrics without coupling storage to Prometheus.
func WithObserver(observer Observer) RepositoryOption {
	return func(repository *Repository) { repository.observer = observer }
}

// NewRepository returns a connectionless bookshelf storage repository.
func NewRepository(options ...RepositoryOption) *Repository {
	repository := &Repository{}
	for _, option := range options {
		if option != nil {
			option(repository)
		}
	}
	return repository
}

// EnsureAccount lazily creates the version-clock row used by a user's pull
// and upload operations.
func (r *Repository) EnsureAccount(ctx context.Context, route routing.Route, userID uint64) error {
	if route.Writer == nil {
		return fmt.Errorf("ensure account: nil writer")
	}
	_, err := route.Writer.ExecContext(ctx, `INSERT IGNORE INTO user_sync_clock
		(slot_id,user_id,current_cache_ver,min_retained_cache_ver,updated_at)
		VALUES (?,?,0,0,NOW(3))`, route.SlotID, userID)
	if err != nil {
		return fmt.Errorf("ensure account: %w", err)
	}
	return nil
}

// LoadPull reads a fully materialized full or delta projection from one
// repeatable-read, read-only snapshot.
func (r *Repository) LoadPull(ctx context.Context, route routing.Route, userID uint64, clientVersion *uint64) (domain.PullProjection, error) {
	if route.Writer == nil {
		return domain.PullProjection{}, fmt.Errorf("load pull: nil writer")
	}
	started := time.Now()
	defer r.observeTransaction("pull", started)
	tx, err := route.Writer.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true})
	if err != nil {
		return domain.PullProjection{}, fmt.Errorf("begin pull snapshot: %w", err)
	}
	committed := false
	defer func() {
		if !committed {
			_ = tx.Rollback()
		}
	}()

	var targetVersion, minRetainedVersion uint64
	if err := tx.QueryRowContext(ctx, `SELECT current_cache_ver, min_retained_cache_ver
		FROM `+quoteIdentifier("user_sync_clock")+`
		WHERE slot_id = ? AND user_id = ?`, route.SlotID, userID).Scan(&targetVersion, &minRetainedVersion); err != nil {
		return domain.PullProjection{}, fmt.Errorf("read pull clock: %w", err)
	}

	mode := pullMode(clientVersion, targetVersion, minRetainedVersion)
	projection := domain.PullProjection{Mode: mode, TargetVersion: targetVersion}
	if mode == domain.SyncDelta && clientVersion != nil && *clientVersion == targetVersion {
		if err := tx.Commit(); err != nil {
			return domain.PullProjection{}, fmt.Errorf("commit pull snapshot: %w", err)
		}
		committed = true
		return projection, nil
	}

	query, args := pullStateQuery(mode, route, userID, clientVersion, targetVersion)
	rows, err := tx.QueryContext(ctx, query, args...)
	if err != nil {
		return domain.PullProjection{}, fmt.Errorf("read pull states: %w", err)
	}
	states, err := materializeBookStates(rows)
	if err != nil {
		return domain.PullProjection{}, fmt.Errorf("materialize pull states: %w", err)
	}
	projection.States = states

	if err := tx.Commit(); err != nil {
		return domain.PullProjection{}, fmt.Errorf("commit pull snapshot: %w", err)
	}
	committed = true
	return projection, nil
}

func (r *Repository) observeTransaction(operation string, started time.Time) {
	if r != nil && r.observer != nil {
		r.observer.ObserveMySQLTransaction(operation, time.Since(started))
	}
}

func (r *Repository) observeCommitUnknown(operation string) {
	if r != nil && r.observer != nil {
		r.observer.ObserveCommitUnknown(operation)
	}
}

func pullMode(clientVersion *uint64, targetVersion, minRetainedVersion uint64) domain.SyncMode {
	if clientVersion != nil && *clientVersion == targetVersion {
		return domain.SyncDelta
	}
	if clientVersion == nil || *clientVersion == 0 || *clientVersion > targetVersion || *clientVersion < minRetainedVersion {
		return domain.SyncFull
	}
	return domain.SyncDelta
}

func pullStateQuery(mode domain.SyncMode, route routing.Route, userID uint64, clientVersion *uint64, targetVersion uint64) (string, []any) {
	const columns = `book_id, book_name, author, cover_uri, shelf_status, added_at, removed_at, last_read_at,
		chapter_id, chapter_order, content_version, anchor_id, anchor_offset, percent_bp, last_op_type,
		last_changed_at_ms, last_device_id, last_change_ver`
	base := `SELECT ` + columns + `
		FROM ` + quoteIdentifier(route.StateTable) + `
		WHERE slot_id = ? AND user_id = ?`
	if mode == domain.SyncFull {
		return base + ` AND shelf_status = ?
		ORDER BY last_changed_at_ms DESC, book_id ASC`, []any{route.SlotID, userID, uint8(1)}
	}
	return base + ` AND last_change_ver > ? AND last_change_ver <= ?
		ORDER BY last_changed_at_ms DESC, book_id ASC`, []any{route.SlotID, userID, *clientVersion, targetVersion}
}

func materializeBookStates(rows *sql.Rows) ([]domain.BookState, error) {
	states := make([]domain.BookState, 0)
	for rows.Next() {
		state, err := scanBookState(rows)
		if err != nil {
			_ = rows.Close()
			return nil, err
		}
		states = append(states, state)
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		return nil, err
	}
	if err := rows.Close(); err != nil {
		return nil, err
	}
	return states, nil
}

func scanBookState(rows *sql.Rows) (domain.BookState, error) {
	var (
		state                                   domain.BookState
		coverURI, anchorID                      sql.NullString
		addedAt, removedAt, lastReadAt          sql.NullTime
		chapterID, chapterOrder, contentVersion nullableUint64
		anchorOffset                            nullableUint64
		shelfStatus, lastOpType                 uint8
		percentBP                               uint16
		lastDeviceID                            []byte
	)
	if err := rows.Scan(
		&state.BookID, &state.BookName, &state.Author, &coverURI, &shelfStatus, &addedAt, &removedAt, &lastReadAt,
		&chapterID, &chapterOrder, &contentVersion, &anchorID, &anchorOffset, &percentBP, &lastOpType,
		&state.LastChangedAtMS, &lastDeviceID, &state.LastChangeVersion,
	); err != nil {
		return domain.BookState{}, err
	}

	operation, err := operationType(lastOpType)
	if err != nil {
		return domain.BookState{}, err
	}
	deviceID, err := uuidString(lastDeviceID)
	if err != nil {
		return domain.BookState{}, err
	}

	state.CoverURI = coverURI.String
	state.OnShelf = shelfStatus == 1
	state.AddedAtMS = unixMilli(addedAt)
	state.RemovedAtMS = unixMilli(removedAt)
	state.LastReadAtMS = unixMilli(lastReadAt)
	state.HasProgress = chapterID.Valid
	if chapterID.Valid {
		if !chapterOrder.Valid || !contentVersion.Valid || !anchorID.Valid || !anchorOffset.Valid {
			return domain.BookState{}, fmt.Errorf("incomplete persisted progress")
		}
		if chapterOrder.Uint64 > math.MaxUint32 {
			return domain.BookState{}, fmt.Errorf("chapter order %d exceeds uint32", chapterOrder.Uint64)
		}
		if anchorOffset.Uint64 > math.MaxUint32 {
			return domain.BookState{}, fmt.Errorf("anchor offset %d exceeds uint32", anchorOffset.Uint64)
		}
		state.ChapterID = chapterID.Uint64
		state.ChapterOrder = uint32(chapterOrder.Uint64)
		state.ContentVersion = contentVersion.Uint64
		state.AnchorID = anchorID.String
		state.AnchorOffset = uint32(anchorOffset.Uint64)
	}
	state.PercentBP = uint16(percentBP)
	state.LastOpType = operation
	state.LastDeviceID = deviceID
	return state, nil
}

type nullableUint64 struct {
	Uint64 uint64
	Valid  bool
}

func (value *nullableUint64) Scan(source any) error {
	value.Uint64 = 0
	value.Valid = false
	switch source := source.(type) {
	case nil:
		return nil
	case int64:
		if source < 0 {
			return fmt.Errorf("cannot scan negative %d as uint64", source)
		}
		value.Uint64 = uint64(source)
	case uint64:
		value.Uint64 = source
	case []byte:
		parsed, err := parseCanonicalUint64(string(source))
		if err != nil {
			return err
		}
		value.Uint64 = parsed
	case string:
		parsed, err := parseCanonicalUint64(source)
		if err != nil {
			return err
		}
		value.Uint64 = parsed
	default:
		return fmt.Errorf("cannot scan %T as uint64", source)
	}
	value.Valid = true
	return nil
}

func parseCanonicalUint64(value string) (uint64, error) {
	if value == "" || (len(value) > 1 && value[0] == '0') {
		return 0, fmt.Errorf("invalid canonical uint64 %q", value)
	}
	for _, character := range value {
		if character < '0' || character > '9' {
			return 0, fmt.Errorf("invalid canonical uint64 %q", value)
		}
	}
	parsed, err := strconv.ParseUint(value, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("invalid canonical uint64 %q: %w", value, err)
	}
	return parsed, nil
}

func unixMilli(value sql.NullTime) int64 {
	if !value.Valid {
		return 0
	}
	return value.Time.UnixMilli()
}

func operationType(value uint8) (domain.OperationType, error) {
	switch value {
	case 1:
		return domain.Add, nil
	case 2:
		return domain.Remove, nil
	case 3:
		return domain.UpdateProgress, nil
	default:
		return "", fmt.Errorf("invalid last operation type %d", value)
	}
}

func uuidString(value []byte) (string, error) {
	if len(value) != 16 {
		return "", fmt.Errorf("invalid binary UUID length %d", len(value))
	}
	encoded := hex.EncodeToString(value)
	return encoded[0:8] + "-" + encoded[8:12] + "-" + encoded[12:16] + "-" + encoded[16:20] + "-" + encoded[20:32], nil
}
