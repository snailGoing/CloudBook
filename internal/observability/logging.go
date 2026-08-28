package observability

import (
	"errors"
	"io"
	"log/slog"
	"strings"
)

// ProcessErrorCode is an allowlisted process-level failure category. These
// values are safe to emit; wrapped causes may contain infrastructure details.
type ProcessErrorCode string

const (
	ProcessErrorInternal     ProcessErrorCode = "INTERNAL_ERROR"
	ProcessErrorConfig       ProcessErrorCode = "CONFIGURATION_ERROR"
	ProcessErrorMySQL        ProcessErrorCode = "MYSQL_ERROR"
	ProcessErrorRedis        ProcessErrorCode = "REDIS_ERROR"
	ProcessErrorKafka        ProcessErrorCode = "KAFKA_ERROR"
	ProcessErrorRouting      ProcessErrorCode = "ROUTING_ERROR"
	ProcessErrorHTTP         ProcessErrorCode = "HTTP_SERVER_ERROR"
	ProcessErrorRelayRuntime ProcessErrorCode = "RELAY_RUNTIME_ERROR"
	ProcessErrorMigration    ProcessErrorCode = "MIGRATION_ERROR"
	ProcessErrorShutdown     ProcessErrorCode = "SHUTDOWN_ERROR"
)

type categorizedProcessError struct {
	code  ProcessErrorCode
	cause error
}

func (err *categorizedProcessError) Error() string                 { return err.cause.Error() }
func (err *categorizedProcessError) Unwrap() error                 { return err.cause }
func (err *categorizedProcessError) processCode() ProcessErrorCode { return err.code }

// CategorizeProcessError preserves a process failure's cause while attaching
// a stable category suitable for logs and alerts.
func CategorizeProcessError(code ProcessErrorCode, err error) error {
	if err == nil {
		return nil
	}
	if !validProcessErrorCode(code) {
		code = ProcessErrorInternal
	}
	return &categorizedProcessError{code: code, cause: err}
}

// ProcessErrorCodeOf returns the first categorized code in an error chain or
// the stable internal fallback for an unclassified failure.
func ProcessErrorCodeOf(err error) ProcessErrorCode {
	var categorized interface{ processCode() ProcessErrorCode }
	if errors.As(err, &categorized) && validProcessErrorCode(categorized.processCode()) {
		return categorized.processCode()
	}
	return ProcessErrorInternal
}

// NewJSONLogger creates a process-scoped structured logger.
func NewJSONLogger(output io.Writer, process string) *slog.Logger {
	if output == nil {
		output = io.Discard
	}
	process = strings.TrimSpace(process)
	if process == "" {
		process = "unknown"
	}
	return slog.New(slog.NewJSONHandler(output, nil)).With("process", process)
}

// LogProcessFailure emits only an allowlisted category. It intentionally does
// not attach err because infrastructure errors may contain secrets or payloads.
func LogProcessFailure(logger *slog.Logger, err error) {
	if logger == nil {
		logger = slog.Default()
	}
	logger.Error("process stopped", "error_code", ProcessErrorCodeOf(err))
}

func validProcessErrorCode(code ProcessErrorCode) bool {
	switch code {
	case ProcessErrorInternal,
		ProcessErrorConfig,
		ProcessErrorMySQL,
		ProcessErrorRedis,
		ProcessErrorKafka,
		ProcessErrorRouting,
		ProcessErrorHTTP,
		ProcessErrorRelayRuntime,
		ProcessErrorMigration,
		ProcessErrorShutdown:
		return true
	default:
		return false
	}
}
