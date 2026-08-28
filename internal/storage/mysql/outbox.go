package mysql

import (
	"context"
	"crypto/rand"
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
	started := time.Now()
	defer r.observeTransaction("outbox_claim", started)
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

	table := quoteIdentifier(route.OutboxTable)
	rows, err := tx.QueryContext(ctx, `SELECT candidate.event_id, candidate.slot_id, candidate.user_id, candidate.cache_ver, candidate.trace_id, candidate.source_device_id, candidate.payload, candidate.retry_count, candidate.available_at, candidate.created_at
		FROM `+table+` AS candidate
		WHERE ((candidate.status = ? AND candidate.available_at <= ?)
			OR (candidate.status = ? AND candidate.available_at <= ?))
			AND NOT EXISTS (SELECT 1 FROM `+table+` AS older
				WHERE older.slot_id = candidate.slot_id AND older.user_id = candidate.user_id
					AND older.cache_ver < candidate.cache_ver AND older.status IN (?, ?))
		ORDER BY candidate.available_at ASC, candidate.cache_ver ASC, candidate.event_id ASC
		LIMIT ? FOR UPDATE SKIP LOCKED`, outboxPending, now, outboxProcessing, now, outboxPending, outboxProcessing, limit)
	if err != nil {
		return nil, fmt.Errorf("select Outbox claims: %w", err)
	}
	events, err := scanOutboxEvents(rows)
	if err != nil {
		return nil, err
	}
	if len(events) > 0 {
		claimToken, err := newClaimToken()
		if err != nil {
			return nil, fmt.Errorf("generate Outbox claim token: %w", err)
		}
		args := make([]any, 0, len(events)+5)
		args = append(args, outboxProcessing, leaseUntil, claimToken[:])
		for index := range events {
			events[index].ClaimToken = claimToken
			args = append(args, events[index].EventID[:])
		}
		args = append(args, outboxPending, outboxProcessing)
		result, err := tx.ExecContext(ctx, `UPDATE `+table+`
			SET status = ?, available_at = ?, claim_token = ?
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
		r.observeCommitUnknown("outbox_claim")
		return nil, fmt.Errorf("commit Outbox claim: %w", err)
	}
	committed = true
	return events, nil
}

// MarkSent transitions one leased event to SENT after all publications finish.
func (r *Repository) MarkSent(ctx context.Context, route routing.Route, event domain.OutboxEvent, publishedAt time.Time) error {
	if err := validateOutboxRoute(route); err != nil {
		return err
	}
	result, err := route.Writer.ExecContext(ctx, `UPDATE `+quoteIdentifier(route.OutboxTable)+`
		SET status = ?, published_at = ?, last_error_code = NULL, claim_token = NULL
		WHERE event_id = ? AND status = ? AND claim_token = ?`, outboxSent, publishedAt.UTC(), event.EventID[:], outboxProcessing, event.ClaimToken[:])
	if err != nil {
		return fmt.Errorf("mark Outbox sent: %w", err)
	}
	return requireOneOutboxTransition(result, "mark Outbox sent")
}

// MarkFailed releases one leased event for retry, or marks it DEAD, while
// persisting only a stable error category.
func (r *Repository) MarkFailed(ctx context.Context, route routing.Route, event domain.OutboxEvent, retryCount uint16, availableAt time.Time, errorCode string, dead bool) error {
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
		SET status = ?, retry_count = ?, available_at = ?, last_error_code = ?, published_at = NULL, claim_token = NULL
		WHERE event_id = ? AND status = ? AND claim_token = ?`, status, retryCount, availableAt.UTC(), errorCode, event.EventID[:], outboxProcessing, event.ClaimToken[:])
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
		var availableAt, createdAt time.Time
		if err := rows.Scan(
			&eventID, &event.SlotID, &event.UserID, &event.CacheVersion, &traceID, &sourceDeviceID,
			&payload, &event.RetryCount, &availableAt, &createdAt,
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
		event.CreatedAt = createdAt.UTC()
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
		return fmt.Errorf("%s: ownership lost (affected %d rows)", operation, affected)
	}
	return nil
}

func newClaimToken() (domain.UUID, error) {
	var token domain.UUID
	if _, err := rand.Read(token[:]); err != nil {
		return domain.UUID{}, err
	}
	token[6] = (token[6] & 0x0f) | 0x40
	token[8] = (token[8] & 0x3f) | 0x80
	return token, nil
}
