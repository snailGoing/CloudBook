package domain

import "sort"

// MergeBatch deterministically applies the valid operations in upload to a
// copied current state. It never mutates current and preserves request order
// for Results even though operations are processed per book and timestamp.
func MergeBatch(current map[uint64]BookState, upload NormalizedUpload) MergeOutcome {
	states := make(map[uint64]BookState, len(current))
	for bookID, state := range current {
		states[bookID] = state
	}

	results := append([]ItemResult(nil), upload.Results...)
	byBook := make(map[uint64][]NormalizedItem, len(upload.Items))
	for _, item := range upload.Items {
		byBook[item.BookID] = append(byBook[item.BookID], item)
	}
	bookIDs := make([]uint64, 0, len(byBook))
	for bookID := range byBook {
		bookIDs = append(bookIDs, bookID)
	}
	sort.Slice(bookIDs, func(i, j int) bool { return bookIDs[i] < bookIDs[j] })

	dirty := make(map[uint64]BookState)
	for _, bookID := range bookIDs {
		items := byBook[bookID]
		sort.Slice(items, func(i, j int) bool {
			return items[i].EffectiveChangedAtMS < items[j].EffectiveChangedAtMS
		})

		for start := 0; start < len(items); {
			end := start + 1
			for end < len(items) && items[end].EffectiveChangedAtMS == items[start].EffectiveChangedAtMS {
				end++
			}
			group := items[start:end]
			if equalTimeConflict(group) {
				for _, item := range group {
					results = append(results, ItemResult{OriginalIndex: item.OriginalIndex, OpID: item.OpID, Status: InvalidTimestamp})
				}
			} else {
				status, changed := mergeOne(states, upload.DeviceID, group[0])
				for _, item := range group {
					results = append(results, ItemResult{OriginalIndex: item.OriginalIndex, OpID: item.OpID, Status: status})
				}
				if changed {
					dirty[bookID] = states[bookID]
				}
			}
			start = end
		}
	}

	sort.Slice(results, func(i, j int) bool { return results[i].OriginalIndex < results[j].OriginalIndex })
	changed := make([]BookState, 0, len(dirty))
	for _, bookID := range bookIDs {
		if state, ok := dirty[bookID]; ok {
			changed = append(changed, state)
		}
	}
	return MergeOutcome{Results: results, Changed: changed}
}

func equalTimeConflict(items []NormalizedItem) bool {
	for _, item := range items[1:] {
		if !sameDesiredContent(items[0], item) {
			return true
		}
	}
	return false
}

func sameDesiredContent(left, right NormalizedItem) bool {
	if left.Type != right.Type {
		return false
	}
	switch left.Type {
	case Add:
		return left.BookName == right.BookName && left.Author == right.Author && left.CoverURI == right.CoverURI
	case Remove:
		return true
	case UpdateProgress:
		return left.ChapterID == right.ChapterID && left.ChapterOrder == right.ChapterOrder && left.ContentVersion == right.ContentVersion && left.AnchorID == right.AnchorID && left.AnchorOffset == right.AnchorOffset && left.PercentBP == right.PercentBP
	default:
		return false
	}
}

func mergeOne(states map[uint64]BookState, deviceID string, item NormalizedItem) (ItemStatus, bool) {
	state, exists := states[item.BookID]
	if exists && item.EffectiveChangedAtMS < state.LastChangedAtMS {
		return MergedServerWins, false
	}
	if exists && item.EffectiveChangedAtMS == state.LastChangedAtMS {
		if itemMatchesState(item, state) {
			return NoChange, false
		}
		return InvalidTimestamp, false
	}
	if item.Type == UpdateProgress && (!exists || !hasMetadata(state)) {
		return InvalidPosition, false
	}
	if item.Type == Remove && !exists {
		return NoChange, false
	}
	if exists && itemMatchesState(item, state) {
		return NoChange, false
	}

	if !exists {
		state = BookState{BookID: item.BookID}
	}
	switch item.Type {
	case Add:
		state.BookName = item.BookName
		state.Author = item.Author
		state.CoverURI = item.CoverURI
		state.OnShelf = true
		state.AddedAtMS = item.EffectiveChangedAtMS
	case Remove:
		state.OnShelf = false
		state.RemovedAtMS = item.EffectiveChangedAtMS
	case UpdateProgress:
		state.HasProgress = true
		state.ChapterID = item.ChapterID
		state.ChapterOrder = item.ChapterOrder
		state.ContentVersion = item.ContentVersion
		state.AnchorID = item.AnchorID
		state.AnchorOffset = item.AnchorOffset
		state.PercentBP = item.PercentBP
		state.LastReadAtMS = item.EffectiveChangedAtMS
	default:
		return InvalidPosition, false
	}
	state.LastOpType = item.Type
	state.LastChangedAtMS = item.EffectiveChangedAtMS
	state.LastDeviceID = deviceID
	states[item.BookID] = state
	return AppliedClientWins, true
}

func hasMetadata(state BookState) bool {
	return state.BookName != "" && state.Author != ""
}

func itemMatchesState(item NormalizedItem, state BookState) bool {
	switch item.Type {
	case Add:
		return state.OnShelf && state.BookName == item.BookName && state.Author == item.Author && state.CoverURI == item.CoverURI
	case Remove:
		return !state.OnShelf
	case UpdateProgress:
		return state.HasProgress && state.ChapterID == item.ChapterID && state.ChapterOrder == item.ChapterOrder && state.ContentVersion == item.ContentVersion && state.AnchorID == item.AnchorID && state.AnchorOffset == item.AnchorOffset && state.PercentBP == item.PercentBP
	default:
		return false
	}
}
