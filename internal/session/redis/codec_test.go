package redis_test

import (
	"math"
	"strings"
	"testing"

	"github.com/klauspost/compress/zstd"
	"github.com/snailGoing/CloudBook/internal/domain"
	redisstore "github.com/snailGoing/CloudBook/internal/session/redis"
)

func TestCodecRoundTripPreservesPagePayload(t *testing.T) {
	want := domain.PullPagePayload{
		Mode: domain.SyncFull,
		Items: []domain.BookState{
			{BookID: 7, BookName: "The Left Hand of Darkness", Author: "Ursula K. Le Guin", CoverURI: "covers/7", OnShelf: true, AddedAtMS: 17, LastReadAtMS: 23, HasProgress: true, ChapterID: 3, ChapterOrder: 2, ContentVersion: 5, AnchorID: "p-18", AnchorOffset: 41, PercentBP: 3400, LastOpType: domain.UpdateProgress, LastChangedAtMS: 23, LastDeviceID: "00000000-0000-4000-8000-000000000001", LastChangeVersion: 9},
			{BookID: 8, BookName: "Kindred", Author: "Octavia E. Butler", OnShelf: false, RemovedAtMS: 28, LastOpType: domain.Remove, LastChangedAtMS: 28, LastDeviceID: "00000000-0000-4000-8000-000000000001", LastChangeVersion: 10},
		},
	}

	encoded, err := redisstore.EncodePage(want)
	if err != nil {
		t.Fatalf("EncodePage() error = %v", err)
	}
	got, err := redisstore.DecodePage(encoded)
	if err != nil {
		t.Fatalf("DecodePage() error = %v", err)
	}
	if !equalPayload(got, want) {
		t.Fatalf("decoded payload = %#v, want %#v", got, want)
	}
}

func TestCodecRoundTripAcceptsSchemaMaximumPage(t *testing.T) {
	state := domain.BookState{
		BookID:            math.MaxUint64,
		BookName:          strings.Repeat("<", 255),
		Author:            strings.Repeat(">", 255),
		CoverURI:          strings.Repeat("&", 512),
		OnShelf:           true,
		AddedAtMS:         math.MaxInt64,
		RemovedAtMS:       math.MaxInt64,
		LastReadAtMS:      math.MaxInt64,
		HasProgress:       true,
		ChapterID:         math.MaxUint64,
		ChapterOrder:      math.MaxUint32,
		ContentVersion:    math.MaxUint64,
		AnchorID:          strings.Repeat("<", 64),
		AnchorOffset:      math.MaxUint32,
		PercentBP:         10_000,
		LastOpType:        domain.UpdateProgress,
		LastChangedAtMS:   math.MaxInt64,
		LastDeviceID:      "ffffffff-ffff-4fff-bfff-ffffffffffff",
		LastChangeVersion: math.MaxUint64,
	}
	want := domain.PullPagePayload{Mode: domain.SyncFull, Items: make([]domain.BookState, 200)}
	for index := range want.Items {
		want.Items[index] = state
		want.Items[index].BookID -= uint64(index)
	}

	encoded, err := redisstore.EncodePage(want)
	if err != nil {
		t.Fatalf("EncodePage() error = %v", err)
	}
	got, err := redisstore.DecodePage(encoded)
	if err != nil {
		t.Fatalf("DecodePage() error = %v", err)
	}
	if !equalPayload(got, want) {
		t.Fatalf("decoded schema-maximum page did not round trip")
	}
}

func TestDecodePageRejectsCorruptCompressedPayload(t *testing.T) {
	_, err := redisstore.DecodePage([]byte("not a zstandard frame"))
	if err == nil {
		t.Fatal("DecodePage() error = nil, want corrupt payload error")
	}
}

func TestDecodePageRejectsDecodedPayloadOverSchemaBound(t *testing.T) {
	// Break caught: a small Redis value expanding without a decoded-size bound
	// can exhaust process memory before JSON validation rejects it.
	encoder, err := zstd.NewWriter(nil)
	if err != nil {
		t.Fatalf("NewWriter() error = %v", err)
	}
	defer encoder.Close()
	raw := []byte(`{"mode":"FULL","items":[],"padding":"` + strings.Repeat("x", redisstore.MaxDecodedPageBytes+1) + `"}`)
	encoded := encoder.EncodeAll(raw, nil)

	if _, err := redisstore.DecodePage(encoded); err == nil {
		t.Fatal("DecodePage(oversized decoded payload) error = nil, want bounded rejection")
	}
}
