package sampler

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
)

// Watermark records how far the frame log has been durably applied. Offset is
// the end byte of the last frame whose effects are committed; Sequence is that
// frame's sequence. It is the single authority that decides which log prefix a
// restart may trust and which suffix must be replayed.
//
// The watermark is written atomically after every batch commit and before every
// checkpoint, so it never advances past a frame whose effects are absent. A
// checkpoint may therefore never claim a committed offset beyond this point.
type Watermark struct {
	Offset   int64  `json:"offset"`
	Sequence uint64 `json:"sequence"`
}

// Less reports whether w is strictly behind other. Both fields must be
// non-decreasing together, so either comparison orders them consistently.
func (w Watermark) Less(other Watermark) bool {
	return w.Offset < other.Offset
}

func (w Watermark) Equal(other Watermark) bool {
	return w.Offset == other.Offset && w.Sequence == other.Sequence
}

func watermarkPath(dir string) string {
	return filepath.Join(dir, "state", "applied.json")
}

// LoadWatermark reads the durable applied watermark. A missing file is a valid
// empty watermark; the bool reports whether a file exists.
func LoadWatermark(dir string) (Watermark, bool, error) {
	payload, err := os.ReadFile(watermarkPath(dir))
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return Watermark{}, false, nil
		}
		return Watermark{}, false, err
	}
	var watermark Watermark
	if err := json.Unmarshal(payload, &watermark); err != nil {
		return Watermark{}, true, fmt.Errorf("applied watermark %s: %w", watermarkPath(dir), err)
	}
	if watermark.Offset < 0 {
		return Watermark{}, true, fmt.Errorf("applied watermark %s has negative offset %d", watermarkPath(dir), watermark.Offset)
	}
	return watermark, true, nil
}

// SaveWatermark atomically publishes w. A watermark never moves backwards; a
// smaller value is rejected so a retried or replayed batch cannot regress the
// durable prefix.
func SaveWatermark(dir string, w Watermark) error {
	if w.Offset < 0 {
		return fmt.Errorf("applied watermark offset %d is negative", w.Offset)
	}
	current, _, err := LoadWatermark(dir)
	if err != nil {
		return err
	}
	if w.Less(current) {
		return fmt.Errorf("applied watermark %d must not move behind %d", w.Offset, current.Offset)
	}
	if w.Equal(current) {
		return nil
	}
	payload, err := json.MarshalIndent(w, "", "  ")
	if err != nil {
		return err
	}
	payload = append(payload, '\n')
	return atomicReplace(watermarkPath(dir), payload, 0o640)
}

// atomicReplace writes payload to a sibling temp file, fsyncs it, then renames
// it over path and fsyncs the parent directory so the rename survives crash.
func atomicReplace(path string, payload []byte, mode os.FileMode) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o750); err != nil {
		return err
	}
	tmp := path + ".tmp"
	file, err := os.OpenFile(tmp, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, mode)
	if err != nil {
		return err
	}
	if _, err := file.Write(payload); err != nil {
		file.Close()
		return err
	}
	if err := file.Sync(); err != nil {
		file.Close()
		return err
	}
	if err := file.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmp, path); err != nil {
		return err
	}
	if dir, err := os.Open(filepath.Dir(path)); err == nil {
		_ = dir.Sync()
		dir.Close()
	}
	return nil
}
