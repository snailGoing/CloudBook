package domain_test

import (
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/snailGoing/CloudBook/internal/domain"
)

const testDeviceID = "00000000-0000-4000-8000-000000000001"

func TestNormalizeCorrectsClockWithoutRejectingOldOfflineOperation(t *testing.T) {
	req := validUpdateRequest()
	req.ClientNowMS = 2_000
	req.Items[0].ChangedAtMS = 1_500

	got, err := domain.NormalizeUpload(req, time.UnixMilli(12_000))
	if err != nil {
		t.Fatalf("NormalizeUpload() error = %v", err)
	}
	if len(got.Results) != 0 {
		t.Fatalf("NormalizeUpload().Results = %#v, want no validation failures", got.Results)
	}
	if got.Items[0].EffectiveChangedAtMS != 11_500 {
		t.Fatalf("EffectiveChangedAtMS = %d, want 11500", got.Items[0].EffectiveChangedAtMS)
	}
}

func TestNormalizeEnforcesV7TextColumnCharacterLimitsWithoutBlockingSibling(t *testing.T) {
	valid := validUpdateRequest().Items[0]
	valid.Type = domain.Add
	valid.BookName = strings.Repeat("界", 255)
	valid.Author = strings.Repeat("a", 255)
	valid.CoverURI = strings.Repeat("c", 512)
	valid.ChapterID = 0
	valid.ContentVersion = 0
	valid.AnchorID = ""
	valid.PercentBP = 0

	for _, test := range []struct {
		name   string
		mutate func(*domain.UploadItem)
	}{
		{name: "book name", mutate: func(item *domain.UploadItem) { item.BookName += "x" }},
		{name: "author", mutate: func(item *domain.UploadItem) { item.Author += "x" }},
		{name: "cover URI", mutate: func(item *domain.UploadItem) { item.CoverURI += "x" }},
		{name: "anchor ID", mutate: func(item *domain.UploadItem) {
			item.Type = domain.UpdateProgress
			item.BookName = ""
			item.Author = ""
			item.CoverURI = ""
			item.ChapterID = 1
			item.ContentVersion = 1
			item.AnchorID = strings.Repeat("a", 65)
		}},
	} {
		t.Run(test.name, func(t *testing.T) {
			invalid := valid
			invalid.OpID = "00000000-0000-4000-8000-000000000099"
			invalid.BookID = 99
			test.mutate(&invalid)
			req := validUpdateRequest()
			req.Items = []domain.UploadItem{invalid, valid}
			got, err := domain.NormalizeUpload(req, time.UnixMilli(120_000))
			if err != nil {
				t.Fatalf("NormalizeUpload() error = %v", err)
			}
			if len(got.Items) != 1 || got.Items[0].BookID != valid.BookID || len(got.Results) != 1 || got.Results[0].Status != domain.InvalidPosition {
				t.Fatalf("NormalizeUpload() = items %#v results %#v, want valid sibling and INVALID_POSITION", got.Items, got.Results)
			}
		})
	}
}

func TestEffectiveTimeRequiresPositiveMySQLDatetime3Range(t *testing.T) {
	maxMySQLMillis := time.Date(9999, 12, 31, 23, 59, 59, 999_000_000, time.UTC).UnixMilli()
	for _, test := range []struct {
		name                      string
		changed, client, received int64
		want                      int64
		wantErr                   bool
	}{
		{name: "maximum representable", changed: 1, client: 1, received: maxMySQLMillis, want: maxMySQLMillis},
		{name: "nonpositive corrected", changed: 1, client: 100, received: 1, wantErr: true},
		{name: "above datetime maximum", changed: 2, client: 1, received: maxMySQLMillis, wantErr: true},
		{name: "arithmetic overflow", changed: 2, client: 1, received: int64(^uint64(0) >> 1), wantErr: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			got, err := domain.EffectiveTime(test.changed, test.client, test.received)
			if test.wantErr {
				if !errors.Is(err, domain.ErrInvalidTimestamp) {
					t.Fatalf("EffectiveTime() = %d, %v, want ErrInvalidTimestamp", got, err)
				}
				return
			}
			if err != nil || got != test.want {
				t.Fatalf("EffectiveTime() = %d, %v, want %d, nil", got, err, test.want)
			}
		})
	}
}

func TestNormalizePreventsInvalidItemsFromReachingMerge(t *testing.T) {
	valid := validUpdateRequest().Items[0]

	tests := []struct {
		name       string
		item       domain.UploadItem
		wantStatus domain.ItemStatus
	}{
		{
			name:       "future operation cannot gain an unfair timestamp win",
			item:       withChangedAt(valid, 400_001),
			wantStatus: domain.InvalidTimestamp,
		},
		{
			name:       "percentage above 10000 cannot persist invalid progress",
			item:       withPercent(valid, 10_001),
			wantStatus: domain.InvalidPosition,
		},
		{
			name: "add without metadata cannot create an unusable state",
			item: domain.UploadItem{
				OpID:        "00000000-0000-4000-8000-000000000012",
				BookID:      8,
				Type:        domain.Add,
				ChangedAtMS: 100_000,
				Author:      "Author",
			},
			wantStatus: domain.InvalidPosition,
		},
		{
			name: "progress without an anchor cannot overwrite a reading position",
			item: domain.UploadItem{
				OpID:           "00000000-0000-4000-8000-000000000013",
				BookID:         8,
				Type:           domain.UpdateProgress,
				ChangedAtMS:    100_000,
				ChapterID:      4,
				ContentVersion: 3,
				PercentBP:      2_500,
			},
			wantStatus: domain.InvalidPosition,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			req := validUpdateRequest()
			req.Items = []domain.UploadItem{tt.item}

			got, err := domain.NormalizeUpload(req, time.UnixMilli(120_000))
			if err != nil {
				t.Fatalf("NormalizeUpload() error = %v", err)
			}
			if len(got.Items) != 0 {
				t.Fatalf("NormalizeUpload().Items = %#v, want invalid item removed", got.Items)
			}
			if len(got.Results) != 1 || got.Results[0].Status != tt.wantStatus || got.Results[0].OpID != tt.item.OpID {
				t.Fatalf("NormalizeUpload().Results = %#v, want %q for %q", got.Results, tt.wantStatus, tt.item.OpID)
			}
		})
	}
}

func TestNormalizeRejectsDuplicateOperationIDsBeforePartialProcessing(t *testing.T) {
	req := validUpdateRequest()
	duplicate := req.Items[0]
	duplicate.BookID = 8
	req.Items = append(req.Items, duplicate)

	_, err := domain.NormalizeUpload(req, time.UnixMilli(120_000))
	if !errors.Is(err, domain.ErrDuplicateOperationID) {
		t.Fatalf("NormalizeUpload() error = %v, want ErrDuplicateOperationID", err)
	}
}

func TestNormalizeKeepsValidSiblingWhenMalformedOperationIDCannotBeCorrelated(t *testing.T) {
	req := validUpdateRequest()
	malformed := req.Items[0]
	malformed.OpID = "not-a-canonical-uuid"
	malformed.BookID = 8
	req.Items = []domain.UploadItem{malformed, req.Items[0]}

	got, err := domain.NormalizeUpload(req, time.UnixMilli(120_000))
	if err != nil {
		t.Fatalf("NormalizeUpload() error = %v, want valid sibling to continue", err)
	}
	if len(got.Items) != 1 || got.Items[0].OpID != "00000000-0000-4000-8000-000000000011" {
		t.Fatalf("NormalizeUpload().Items = %#v, want only the valid sibling", got.Items)
	}
	if len(got.Results) != 1 || got.Results[0].OriginalIndex != 0 || got.Results[0].OpID != "not-a-canonical-uuid" || got.Results[0].Status != domain.InvalidPosition {
		t.Fatalf("NormalizeUpload().Results = %#v, want INVALID_POSITION for malformed operation ID", got.Results)
	}
}

func validUpdateRequest() domain.UploadRequest {
	return domain.UploadRequest{
		CacheVersion: 4,
		DeviceID:     testDeviceID,
		ClientNowMS:  100_000,
		Items: []domain.UploadItem{{
			OpID:           "00000000-0000-4000-8000-000000000011",
			BookID:         7,
			Type:           domain.UpdateProgress,
			ChangedAtMS:    99_000,
			ChapterID:      4,
			ChapterOrder:   10,
			ContentVersion: 3,
			AnchorID:       "paragraph-7",
			AnchorOffset:   13,
			PercentBP:      2_500,
		}},
	}
}

func withChangedAt(item domain.UploadItem, changedAtMS int64) domain.UploadItem {
	item.ChangedAtMS = changedAtMS
	return item
}

func withPercent(item domain.UploadItem, percentBP uint16) domain.UploadItem {
	item.PercentBP = percentBP
	return item
}
