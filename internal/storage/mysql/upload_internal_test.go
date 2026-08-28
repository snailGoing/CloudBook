package mysql

import (
	"math"
	"testing"

	"github.com/snailGoing/CloudBook/internal/domain"
)

func TestRedactedChangePayloadEncodesCacheVersionAsDecimalString(t *testing.T) {
	got, err := redactedChangePayload(math.MaxUint64, []domain.BookState{{BookID: math.MaxUint64, LastOpType: domain.Add}})
	if err != nil {
		t.Fatalf("redactedChangePayload() error = %v", err)
	}
	want := `{"cache_version":"18446744073709551615","changes":[{"book_id":"18446744073709551615","type":"ADD"}]}`
	if string(got) != want {
		t.Fatalf("redactedChangePayload() = %s, want %s", got, want)
	}
}
