// Package redis stores immutable, compressed pull pagination sessions.
package redis

import (
	"encoding/json"
	"fmt"

	"github.com/klauspost/compress/zstd"
	"github.com/snailGoing/CloudBook/internal/domain"
)

// MaxDecodedPageBytes bounds one 200-item page after decompression. It is
// intentionally larger than the maximum JSON representation of schema-sized
// book fields while preventing a small corrupted Redis value from expanding
// without limit.
const MaxDecodedPageBytes = 1 << 20

var (
	pageEncoder, _ = zstd.NewWriter(nil)
	pageDecoder, _ = zstd.NewReader(nil, zstd.WithDecoderMaxMemory(MaxDecodedPageBytes))
)

// EncodePage serializes a session page as JSON compressed with Zstandard.
func EncodePage(page domain.PullPagePayload) ([]byte, error) {
	raw, err := json.Marshal(page)
	if err != nil {
		return nil, fmt.Errorf("marshal pull page: %w", err)
	}
	return pageEncoder.EncodeAll(raw, nil), nil
}

// DecodePage decodes a JSON plus Zstandard session page.
func DecodePage(encoded []byte) (domain.PullPagePayload, error) {
	raw, err := pageDecoder.DecodeAll(encoded, nil)
	if err != nil {
		return domain.PullPagePayload{}, fmt.Errorf("decompress pull page: %w", err)
	}
	var page domain.PullPagePayload
	if err := json.Unmarshal(raw, &page); err != nil {
		return domain.PullPagePayload{}, fmt.Errorf("unmarshal pull page: %w", err)
	}
	return page, nil
}
