package domain

import (
	"math"
	"strings"
	"time"
	"unicode/utf8"
)

const (
	maxUploadItems      = 200
	maxBookNameRunes    = 255
	maxAuthorRunes      = 255
	maxCoverURIRunes    = 512
	maxAnchorIDRunes    = 64
	maxMySQLDateTime3MS = int64(253402300799999)
)

// EffectiveTime corrects a client operation timestamp using the observed
// client-to-server clock offset. Old offline operations remain valid.
func EffectiveTime(changedAtMS, clientNowMS, receivedAtMS int64) (int64, error) {
	if changedAtMS <= 0 || clientNowMS <= 0 || receivedAtMS <= 0 || receivedAtMS > maxMySQLDateTime3MS {
		return 0, ErrInvalidTimestamp
	}
	if changedAtMS > clientNowMS && changedAtMS-clientNowMS > 300_000 {
		return 0, ErrInvalidTimestamp
	}
	delta := changedAtMS - clientNowMS
	if delta > 0 && receivedAtMS > math.MaxInt64-delta {
		return 0, ErrInvalidTimestamp
	}
	effective := receivedAtMS + delta
	if effective <= 0 || effective > maxMySQLDateTime3MS {
		return 0, ErrInvalidTimestamp
	}
	return effective, nil
}

// NormalizeUpload validates request-wide fields, corrects timestamps, and
// separates item-level failures from mergeable operations.
func NormalizeUpload(req UploadRequest, receivedAt time.Time) (NormalizedUpload, error) {
	if len(req.Items) == 0 || len(req.Items) > maxUploadItems || req.ClientNowMS <= 0 {
		return NormalizedUpload{}, ErrInvalidUpload
	}
	if !isCanonicalUUID(req.DeviceID) {
		return NormalizedUpload{}, ErrInvalidDeviceID
	}

	seenOperationIDs := make(map[string]struct{}, len(req.Items))
	for _, item := range req.Items {
		if !isCanonicalUUID(item.OpID) {
			continue
		}
		if _, exists := seenOperationIDs[item.OpID]; exists {
			return NormalizedUpload{}, ErrDuplicateOperationID
		}
		seenOperationIDs[item.OpID] = struct{}{}
	}

	receivedAtMS := receivedAt.UnixMilli()
	normalized := NormalizedUpload{
		CacheVersion: req.CacheVersion,
		DeviceID:     req.DeviceID,
		ReceivedAtMS: receivedAtMS,
		Items:        make([]NormalizedItem, 0, len(req.Items)),
		Results:      make([]ItemResult, 0),
	}
	for index, item := range req.Items {
		if !isCanonicalUUID(item.OpID) {
			normalized.Results = append(normalized.Results, ItemResult{OriginalIndex: index, OpID: item.OpID, Status: InvalidPosition})
			continue
		}
		effectiveChangedAtMS, err := EffectiveTime(item.ChangedAtMS, req.ClientNowMS, receivedAtMS)
		if err != nil {
			normalized.Results = append(normalized.Results, ItemResult{OriginalIndex: index, OpID: item.OpID, Status: InvalidTimestamp})
			continue
		}
		if !validItemPosition(item) {
			normalized.Results = append(normalized.Results, ItemResult{OriginalIndex: index, OpID: item.OpID, Status: InvalidPosition})
			continue
		}
		normalized.Items = append(normalized.Items, NormalizedItem{
			OriginalIndex:        index,
			OpID:                 item.OpID,
			BookID:               item.BookID,
			Type:                 item.Type,
			EffectiveChangedAtMS: effectiveChangedAtMS,
			BookName:             item.BookName,
			Author:               item.Author,
			CoverURI:             item.CoverURI,
			ChapterID:            item.ChapterID,
			ChapterOrder:         item.ChapterOrder,
			ContentVersion:       item.ContentVersion,
			AnchorID:             item.AnchorID,
			AnchorOffset:         item.AnchorOffset,
			PercentBP:            item.PercentBP,
		})
	}
	return normalized, nil
}

func validItemPosition(item UploadItem) bool {
	if item.BookID == 0 || !validTextField(item.BookName, maxBookNameRunes) || !validTextField(item.Author, maxAuthorRunes) ||
		!validTextField(item.CoverURI, maxCoverURIRunes) || !validTextField(item.AnchorID, maxAnchorIDRunes) {
		return false
	}
	switch item.Type {
	case Add:
		return strings.TrimSpace(item.BookName) != "" && strings.TrimSpace(item.Author) != ""
	case Remove:
		return true
	case UpdateProgress:
		return item.ChapterID > 0 && item.ContentVersion > 0 && strings.TrimSpace(item.AnchorID) != "" && item.PercentBP <= 10_000
	default:
		return false
	}
}

func validTextField(value string, maximum int) bool {
	return utf8.ValidString(value) && utf8.RuneCountInString(value) <= maximum
}

func isCanonicalUUID(value string) bool {
	if len(value) != 36 {
		return false
	}
	for index := range value {
		if index == 8 || index == 13 || index == 18 || index == 23 {
			if value[index] != '-' {
				return false
			}
			continue
		}
		if !((value[index] >= '0' && value[index] <= '9') || (value[index] >= 'a' && value[index] <= 'f')) {
			return false
		}
	}
	return true
}
