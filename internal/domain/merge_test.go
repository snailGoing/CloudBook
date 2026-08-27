package domain_test

import (
	"testing"

	"github.com/snailGoing/CloudBook/internal/domain"
)

func TestMergeRemovePreservesProgressInsteadOfErasingHistory(t *testing.T) {
	current := map[uint64]domain.BookState{7: stateWithProgress(7, 3_000)}

	out := domain.MergeBatch(current, normalizedRemove(7, 4_000))

	if len(out.Changed) != 1 {
		t.Fatalf("Changed = %#v, want one tombstone", out.Changed)
	}
	if out.Changed[0].OnShelf {
		t.Fatal("Changed[0].OnShelf = true, want false")
	}
	if out.Changed[0].PercentBP != 3_000 {
		t.Fatalf("Changed[0].PercentBP = %d, want 3000", out.Changed[0].PercentBP)
	}
	if out.Results[0].Status != domain.AppliedClientWins {
		t.Fatalf("Results[0].Status = %q, want %q", out.Results[0].Status, domain.AppliedClientWins)
	}
	if current[7].OnShelf != true || current[7].PercentBP != 3_000 {
		t.Fatalf("MergeBatch mutated current state: %#v", current[7])
	}
}

func TestMergeRejectsProgressWithoutExistingMetadataInsteadOfCreatingPartialBook(t *testing.T) {
	out := domain.MergeBatch(nil, normalizedProgress(7, 4_000))
	if len(out.Results) != 1 || out.Results[0].Status != domain.InvalidPosition {
		t.Fatalf("Results = %#v, want INVALID_POSITION", out.Results)
	}
	if len(out.Changed) != 0 {
		t.Fatalf("Changed = %#v, want no partial state", out.Changed)
	}
}

func TestMergeRejectsMetadataLessProgressAtEqualTimestampBeforeNoChangeComparison(t *testing.T) {
	progress := normalizedProgress(7, 4_000)
	current := map[uint64]domain.BookState{7: {
		BookID:          7,
		HasProgress:     true,
		ChapterID:       4,
		ChapterOrder:    10,
		ContentVersion:  3,
		AnchorID:        "paragraph-7",
		AnchorOffset:    13,
		PercentBP:       3_000,
		LastChangedAtMS: 4_000,
	}}

	out := domain.MergeBatch(current, progress)
	if len(out.Results) != 1 || out.Results[0].Status != domain.InvalidPosition {
		t.Fatalf("Results = %#v, want INVALID_POSITION", out.Results)
	}
	if len(out.Changed) != 0 {
		t.Fatalf("Changed = %#v, want no invalid state rewrite", out.Changed)
	}
}

func TestMergeAppliesAddAndPreservesExistingProgress(t *testing.T) {
	current := map[uint64]domain.BookState{7: stateWithProgress(7, 3_000)}
	upload := normalizedAdd(7, 4_000, "New title", "New author")

	out := domain.MergeBatch(current, upload)

	if len(out.Changed) != 1 {
		t.Fatalf("Changed = %#v, want one state", out.Changed)
	}
	got := out.Changed[0]
	if !got.OnShelf || got.BookName != "New title" || got.Author != "New author" || got.PercentBP != 3_000 {
		t.Fatalf("Changed[0] = %#v, want updated metadata with preserved 3000 bp progress", got)
	}
}

func TestMergeCreatesStateForAdd(t *testing.T) {
	out := domain.MergeBatch(nil, normalizedAdd(7, 4_000, "Title", "Author"))
	if len(out.Changed) != 1 {
		t.Fatalf("Changed = %#v, want created state", out.Changed)
	}
	got := out.Changed[0]
	if got.BookID != 7 || !got.OnShelf || got.BookName != "Title" || got.Author != "Author" || got.HasProgress {
		t.Fatalf("Changed[0] = %#v, want new shelf state without progress", got)
	}
}

func TestMergeReturnsNoChangeForRemoveOfAbsentBook(t *testing.T) {
	out := domain.MergeBatch(nil, normalizedRemove(7, 4_000))
	if len(out.Results) != 1 || out.Results[0].Status != domain.NoChange {
		t.Fatalf("Results = %#v, want NO_CHANGE", out.Results)
	}
	if len(out.Changed) != 0 {
		t.Fatalf("Changed = %#v, want no state", out.Changed)
	}
}

func TestMergeLetsCurrentStateWinOverOlderOperation(t *testing.T) {
	current := map[uint64]domain.BookState{7: stateWithProgress(7, 3_000)}
	older := normalizedProgress(7, 2_999)

	out := domain.MergeBatch(current, older)
	if len(out.Results) != 1 || out.Results[0].Status != domain.MergedServerWins {
		t.Fatalf("Results = %#v, want MERGED_SERVER_WINS", out.Results)
	}
	if len(out.Changed) != 0 {
		t.Fatalf("Changed = %#v, want no state", out.Changed)
	}
}

func TestMergeReturnsNoChangeForIdenticalDesiredState(t *testing.T) {
	current := map[uint64]domain.BookState{7: stateWithProgress(7, 3_000)}
	same := normalizedProgress(7, 4_000)

	out := domain.MergeBatch(current, same)
	if len(out.Results) != 1 || out.Results[0].Status != domain.NoChange {
		t.Fatalf("Results = %#v, want NO_CHANGE", out.Results)
	}
	if len(out.Changed) != 0 {
		t.Fatalf("Changed = %#v, want no state", out.Changed)
	}
}

func TestMergeRejectsEqualTimestampConflictWithoutRequestOrderWinner(t *testing.T) {
	upload := domain.NormalizedUpload{
		DeviceID: testDeviceID,
		Items: []domain.NormalizedItem{
			addItem(0, 7, 4_000, "Title A", "Author"),
			addItem(1, 7, 4_000, "Title B", "Author"),
		},
	}

	out := domain.MergeBatch(nil, upload)
	if len(out.Results) != 2 || out.Results[0].Status != domain.InvalidTimestamp || out.Results[1].Status != domain.InvalidTimestamp {
		t.Fatalf("Results = %#v, want both equal-time contenders INVALID_TIMESTAMP", out.Results)
	}
	if len(out.Changed) != 0 {
		t.Fatalf("Changed = %#v, want no request-order winner", out.Changed)
	}
}

func TestMergeCoalescesIdenticalEqualTimestampOperationsIntoOneChangedState(t *testing.T) {
	upload := domain.NormalizedUpload{
		DeviceID: testDeviceID,
		Items: []domain.NormalizedItem{
			addItem(0, 7, 4_000, "Title", "Author"),
			addItem(1, 7, 4_000, "Title", "Author"),
		},
	}

	out := domain.MergeBatch(nil, upload)
	if len(out.Results) != 2 || out.Results[0].Status != domain.AppliedClientWins || out.Results[1].Status != domain.AppliedClientWins {
		t.Fatalf("Results = %#v, want both identical operations applied", out.Results)
	}
	if len(out.Changed) != 1 || out.Changed[0].BookID != 7 || !out.Changed[0].OnShelf || out.Changed[0].BookName != "Title" {
		t.Fatalf("Changed = %#v, want one created shelf state", out.Changed)
	}
}

func TestMergeProcessesBooksAndTimesDeterministicallyButReturnsRequestOrder(t *testing.T) {
	upload := domain.NormalizedUpload{
		DeviceID: testDeviceID,
		Items: []domain.NormalizedItem{
			removeItem(0, 9, 6_000),
			addItem(1, 7, 5_000, "Seven", "Author"),
			addItem(2, 9, 5_000, "Nine", "Author"),
		},
	}

	out := domain.MergeBatch(nil, upload)
	if len(out.Results) != 3 {
		t.Fatalf("Results = %#v, want one result per request item", out.Results)
	}
	for index, result := range out.Results {
		if result.OpID != upload.Items[index].OpID || result.Status != domain.AppliedClientWins {
			t.Fatalf("Results[%d] = %#v, want applied result for original item %q", index, result, upload.Items[index].OpID)
		}
	}
	if len(out.Changed) != 2 || out.Changed[0].BookID != 7 || out.Changed[1].BookID != 9 || out.Changed[1].OnShelf {
		t.Fatalf("Changed = %#v, want final states sorted by book with book 9 removed", out.Changed)
	}
}

func stateWithProgress(bookID uint64, percentBP uint16) domain.BookState {
	return domain.BookState{
		BookID:          bookID,
		BookName:        "Title",
		Author:          "Author",
		OnShelf:         true,
		HasProgress:     true,
		ChapterID:       4,
		ChapterOrder:    10,
		ContentVersion:  3,
		AnchorID:        "paragraph-7",
		AnchorOffset:    13,
		PercentBP:       percentBP,
		LastReadAtMS:    3_000,
		LastChangedAtMS: 3_000,
		LastOpType:      domain.UpdateProgress,
		LastDeviceID:    testDeviceID,
	}
}

func normalizedAdd(bookID uint64, effectiveMS int64, bookName, author string) domain.NormalizedUpload {
	return domain.NormalizedUpload{DeviceID: testDeviceID, Items: []domain.NormalizedItem{addItem(0, bookID, effectiveMS, bookName, author)}}
}

func normalizedRemove(bookID uint64, effectiveMS int64) domain.NormalizedUpload {
	return domain.NormalizedUpload{DeviceID: testDeviceID, Items: []domain.NormalizedItem{removeItem(0, bookID, effectiveMS)}}
}

func normalizedProgress(bookID uint64, effectiveMS int64) domain.NormalizedUpload {
	return domain.NormalizedUpload{DeviceID: testDeviceID, Items: []domain.NormalizedItem{{
		OriginalIndex:        0,
		OpID:                 "00000000-0000-4000-8000-000000000021",
		BookID:               bookID,
		Type:                 domain.UpdateProgress,
		EffectiveChangedAtMS: effectiveMS,
		ChapterID:            4,
		ChapterOrder:         10,
		ContentVersion:       3,
		AnchorID:             "paragraph-7",
		AnchorOffset:         13,
		PercentBP:            3_000,
	}}}
}

func addItem(index int, bookID uint64, effectiveMS int64, bookName, author string) domain.NormalizedItem {
	return domain.NormalizedItem{
		OriginalIndex:        index,
		OpID:                 "00000000-0000-4000-8000-0000000000" + string(rune('3'+index)),
		BookID:               bookID,
		Type:                 domain.Add,
		EffectiveChangedAtMS: effectiveMS,
		BookName:             bookName,
		Author:               author,
	}
}

func removeItem(index int, bookID uint64, effectiveMS int64) domain.NormalizedItem {
	return domain.NormalizedItem{
		OriginalIndex:        index,
		OpID:                 "00000000-0000-4000-8000-0000000000" + string(rune('4'+index)),
		BookID:               bookID,
		Type:                 domain.Remove,
		EffectiveChangedAtMS: effectiveMS,
	}
}
