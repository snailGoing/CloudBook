package observability_test

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/snailGoing/CloudBook/internal/observability"
)

func TestProcessFailureLogIsJSONWithStableCategoryAndNoRawCause(t *testing.T) {
	const secret = "bookshelf:password@tcp(mysql.internal:3306)/bookshelf book_name=private-title"
	cause := errors.New(secret)
	categorized := observability.CategorizeProcessError(observability.ProcessErrorMySQL, cause)
	err := errors.Join(fmt.Errorf("start API: %w", categorized), observability.CategorizeProcessError(observability.ProcessErrorShutdown, errors.New("close failed")))

	var output bytes.Buffer
	logger := observability.NewJSONLogger(&output, "bookshelf-api")
	observability.LogProcessFailure(logger, err)

	var entry map[string]any
	if decodeErr := json.Unmarshal(output.Bytes(), &entry); decodeErr != nil {
		t.Fatalf("decode log %q: %v", output.String(), decodeErr)
	}
	if entry["process"] != "bookshelf-api" || entry["level"] != "ERROR" || entry["msg"] != "process stopped" || entry["error_code"] != string(observability.ProcessErrorMySQL) {
		t.Fatalf("log entry = %#v, want process, level, message, and stable MySQL category", entry)
	}
	if strings.Contains(output.String(), secret) || strings.Contains(output.String(), "password") || strings.Contains(output.String(), "private-title") {
		t.Fatalf("process log leaked raw cause: %s", output.String())
	}
	if !errors.Is(err, cause) {
		t.Fatal("categorized process error did not preserve its cause")
	}
}

func TestUnknownProcessFailureUsesStableInternalCategory(t *testing.T) {
	if got := observability.ProcessErrorCodeOf(errors.New("unclassified")); got != observability.ProcessErrorInternal {
		t.Fatalf("ProcessErrorCodeOf() = %q, want %q", got, observability.ProcessErrorInternal)
	}
}
