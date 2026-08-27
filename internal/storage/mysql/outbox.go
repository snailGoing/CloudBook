package mysql

import (
	"context"
	"database/sql"
	"fmt"
	"regexp"
	"time"

	"github.com/snailGoing/CloudBook/internal/domain"
	"github.com/snailGoing/CloudBook/internal/routing"
)

const (
	outboxPending    uint8 = 0
	outboxProcessing uint8 = 1
	outboxSent       uint8 = 2
	outboxDead       uint8 = 3
)

var stableErrorCode = regexp.MustCompile(`^[A-Z][A-Z0-9_]{0,63}$`)

// Claim leases eligible pending or expired-processing events in a short
// transaction and returns only after the lease update commits.
func (r *Repository) Claim(ctx context.Context, route routing.Route, now, leaseUntil time.Time, limit int) ([]domain.OutboxEvent, error) {
	if err := validateOutboxRoute(route); err != nil {
		return nil, err
	}
	if limit <= 0 {
		return nil, fmt.Errorf("claim Outbox: limit must be positive")
	}
	if !leaseUntil.After(now) {
		return nil, fmt.Errorf("claim Outbox: lease must end after claim time")
	}
	now = now.UTC()
	leaseUntil = leaseUntil.UTC()
	tx, err := route.Writer.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return nil, fmt.Errorf("begin Outbox claim: %w", err)
	}
	committed := false
	defer func() {
		if !committed {
			_ = tx.Rollback()
		}
	}()

	rows, err := tx.QueryContext(ctx, `SELECT event_id, slot_id, user_id, cache_ver, trace_id, source_device_id, payload, retry_count, available_at
		FROM `+quoteIdentifier(route.OutboxTable)+`
		WHERE (status = ? AND available_at <= ?)
			OR (status = ? AND available_at <= ?)
		ORDER BY available_at ASC, event_id ASC
		LIMIT ? FOR UPDATE SKIP LOCKED`, outboxPending, now, outboxProcessing, now, limit)
	if err != nil {
		return nil, fmt.Errorf("select Outbox claims: %w", err)
	}
	events, err := scanOutboxEvents(rows)
	if err != nil {
		return nil, err
	}
	if len(events) > 0 {
		args := make([]any, 0, len(events)+4)
		args = append(args, outboxProcessing, leaseUntil)
		for index := range events {
			args = append(args, events[index].EventID[:])
		}
		args = append(args, outboxPending, outboxProcessing)
		result, err := tx.ExecContext(ctx, `UPDATE `+quoteIdentifier(route.OutboxTable)+`
			SET status = ?, available_at = ?
			WHERE event_id IN (`+bindMarkers(len(events))+`) AND status IN (?, ?)`, args...)
		if err != nil {
			return nil, fmt.Errorf("lease Outbox claims: %w", err)
		}
		affected, err := result.RowsAffected()
		if err != nil {
			return nil, fmt.Errorf("inspect Outbox lease update: %w", err)
		}
		if affected != int64(len(events)) {
			return nil, fmt.Errorf("lease Outbox claims: affected %d rows, want %d", affected, len(events))
		}
	}
	if err := tx.Commit(); err != nil {
		return nil, fmt.Errorf("commit Outbox claim: %w", err)
	}
	committed = true
	return events, nil
}

// MarkSent transitions one leased event to SENT after all publications finish.
func (r *Repository) MarkSent(ctx context.Context, route routing.Route, eventID domain.UUID, publishedAt time.Time) error {
	if err := validateOutboxRoute(route); err != nil {
		return err
	}
	result, err := route.Writer.ExecContext(ctx, `UPDATE `+quoteIdentifier(route.OutboxTable)+`
		SET status = ?, published_at = ?, last_error_code = NULL
		WHERE event_id = ? AND status = ?`, outboxSent, publishedAt.UTC(), eventID[:], outboxProcessing)
	if err != nil {
		return fmt.Errorf("mark Outbox sent: %w", err)
	}
	return requireOneOutboxTransition(result, "mark Outbox sent")
}

// MarkFailed releases one leased event for retry, or marks it DEAD, while
// persisting only a stable error category.
func (r *Repository) MarkFailed(ctx context.Context, route routing.Route, eventID domain.UUID, retryCount uint16, availableAt time.Time, errorCode string, dead bool) error {
	if err := validateOutboxRoute(route); err != nil {
		return err
	}
	if !stableErrorCode.MatchString(errorCode) {
		return fmt.Errorf("mark Outbox failed: invalid stable error code")
	}
	status := outboxPending
	if dead {
		status = outboxDead
	}
	result, err := route.Writer.ExecContext(ctx, `UPDATE `+quoteIdentifier(route.OutboxTable)+`
		SET status = ?, retry_count = ?, available_at = ?, last_error_code = ?, published_at = NULL
		WHERE event_id = ? AND status = ?`, status, retryCount, availableAt.UTC(), errorCode, eventID[:], outboxProcessing)
	if err != nil {
		return fmt.Errorf("mark Outbox failed: %w", err)
	}
	return requireOneOutboxTransition(result, "mark Outbox failed")
}

func validateOutboxRoute(route routing.Route) error {
	if route.Writer == nil {
		return fmt.Errorf("Outbox: nil writer")
	}
	if !isGeneratedTable(route.OutboxTable, "outbox_event", 4, 2) {
		return fmt.Errorf("Outbox: invalid table %q", route.OutboxTable)
	}
	return nil
}

func scanOutboxEvents(rows *sql.Rows) ([]domain.OutboxEvent, error) {
	events := make([]domain.OutboxEvent, 0)
	for rows.Next() {
		var event domain.OutboxEvent
		var eventID, traceID, sourceDeviceID, payload []byte
		var availableAt time.Time
		if err := rows.Scan(
			&eventID, &event.SlotID, &event.UserID, &event.CacheVersion, &traceID, &sourceDeviceID,
			&payload, &event.RetryCount, &availableAt,
		); err != nil {
			_ = rows.Close()
			return nil, fmt.Errorf("scan Outbox claim: %w", err)
		}
		if len(eventID) != len(event.EventID) || len(traceID) != len(event.TraceID) || len(sourceDeviceID) != len(event.SourceDeviceID) {
			_ = rows.Close()
			return nil, fmt.Errorf("scan Outbox claim: invalid binary UUID length")
		}
		copy(event.EventID[:], eventID)
		copy(event.TraceID[:], traceID)
		copy(event.SourceDeviceID[:], sourceDeviceID)
		event.Payload = append([]byte(nil), payload...)
		event.AvailableAt = availableAt.UTC()
		events = append(events, event)
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		return nil, fmt.Errorf("iterate Outbox claims: %w", err)
	}
	if err := rows.Close(); err != nil {
		return nil, fmt.Errorf("close Outbox claims: %w", err)
	}
	return events, nil
}

func requireOneOutboxTransition(result sql.Result, operation string) error {
	affected, err := result.RowsAffected()
	if err != nil {
		return fmt.Errorf("%s: inspect update: %w", operation, err)
	}
	if affected != 1 {
		return fmt.Errorf("%s: affected %d rows, want 1", operation, affected)
	}
	return nil
}
