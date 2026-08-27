package mysql

import (
	"fmt"
	"math"
	"testing"
)

func TestNullableUint64ScanAcceptsDatabaseRepresentations(t *testing.T) {
	tests := []struct {
		name      string
		input     any
		want      uint64
		wantValid bool
	}{
		{name: "null", input: nil},
		{name: "signed zero", input: int64(0), wantValid: true},
		{name: "signed positive", input: int64(42), want: 42, wantValid: true},
		{name: "native unsigned maximum", input: uint64(math.MaxUint64), want: math.MaxUint64, wantValid: true},
		{name: "decimal bytes maximum", input: []byte("18446744073709551615"), want: math.MaxUint64, wantValid: true},
		{name: "decimal string", input: "42", want: 42, wantValid: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var got nullableUint64
			if err := got.Scan(tt.input); err != nil {
				t.Fatalf("Scan(%T(%v)) error = %v", tt.input, tt.input, err)
			}
			if got.Uint64 != tt.want || got.Valid != tt.wantValid {
				t.Fatalf("Scan(%T(%v)) = %#v, want value %d valid %t", tt.input, tt.input, got, tt.want, tt.wantValid)
			}
		})
	}
}

func TestNullableUint64ScanRejectsInvalidOrOutOfRangeValues(t *testing.T) {
	tests := []any{
		int64(-1),
		[]byte(""),
		[]byte("01"),
		[]byte("18446744073709551616"),
		[]byte("12x"),
		"-1",
		float64(1),
	}
	for index, input := range tests {
		t.Run(fmt.Sprintf("case_%d", index), func(t *testing.T) {
			var got nullableUint64
			if err := got.Scan(input); err == nil {
				t.Fatalf("Scan(%T(%v)) error = nil, want rejection", input, input)
			}
		})
	}
}
