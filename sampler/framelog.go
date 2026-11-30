package sampler

import (
	"bufio"
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"sync"
)

var frameMagic = [4]byte{'M', 'F', 'R', '2'}

const (
	frameHeaderSize = 4 + 1 + 1 + 8 + 4 + 4
	frameVersion    = byte(2)
	maxFramePayload = 8 << 20
)

type FrameType byte

const (
	FrameSample     FrameType = 1
	FrameClock      FrameType = 2
	FrameIdentity   FrameType = 3
	FrameCheckpoint FrameType = 4
)

type Frame struct {
	Offset   int64           `json:"offset"`
	Version  byte            `json:"version"`
	Type     FrameType       `json:"type"`
	Sequence uint64          `json:"sequence"`
	Payload  json.RawMessage `json:"payload"`
	Checksum uint32          `json:"checksum"`
}

// EndOffset is the byte position immediately after this frame. It is the only
// safe place to resume appending or to record as an applied prefix.
func (f Frame) EndOffset() int64 {
	return f.Offset + int64(frameHeaderSize) + int64(len(f.Payload))
}

// CorruptTailError reports that the frame log could not be decoded to its full
// length. ValidOffset is the last byte boundary that held a verified frame; it
// is preserved so an operator can repair to exactly that point. Open never
// truncates automatically.
type CorruptTailError struct {
	Path        string
	ValidOffset int64
	Size        int64
	Err         error
}

func (e *CorruptTailError) Error() string {
	return fmt.Sprintf("frame log %s is not usable: valid offset %d of %d bytes: %v", e.Path, e.ValidOffset, e.Size, e.Err)
}

func (e *CorruptTailError) Unwrap() error { return e.Err }

type LogPosition struct {
	Offset   int64  `json:"offset"`
	End      int64  `json:"end,omitempty"`
	Sequence uint64 `json:"sequence"`
	Digest   string `json:"digest"`
}

type FrameLog struct {
	mu       sync.Mutex
	path     string
	file     *os.File
	offset   int64
	sequence uint64
	poisoned error
}

// truncateLocked rolls a failed append back to start so the on-disk log ends on
// a frame boundary that the running process still agrees with.
func (l *FrameLog) truncateLocked(start int64) error {
	if err := l.file.Truncate(start); err != nil {
		return err
	}
	if _, err := l.file.Seek(start, io.SeekStart); err != nil {
		return err
	}
	return l.file.Sync()
}

func OpenFrameLog(path string) (*FrameLog, error) {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return nil, err
	}
	file, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE, 0o640)
	if err != nil {
		return nil, err
	}
	frames, valid, scanErr := scanFrames(file)
	// A scan error always leaves `valid` at the last verified frame boundary.
	// We fall through to the size comparison below so the caller still receives
	// the preserved offset inside a CorruptTailError instead of a bare error.
	if scanErr == nil {
		if stat, statErr := file.Stat(); statErr != nil {
			file.Close()
			return nil, statErr
		} else if stat.Size() != valid {
			file.Close()
			return nil, &CorruptTailError{Path: path, ValidOffset: valid, Size: stat.Size(),
				Err: fmt.Errorf("truncated or corrupt tail at offset %d of %d", valid, stat.Size())}
		}
	} else {
		size := int64(-1)
		if stat, statErr := file.Stat(); statErr == nil {
			size = stat.Size()
		}
		file.Close()
		// Never truncate automatically and never accept a partial tail.
		return nil, &CorruptTailError{Path: path, ValidOffset: valid, Size: size, Err: scanErr}
	}
	var seq uint64
	if len(frames) > 0 {
		seq = frames[len(frames)-1].Sequence
	}
	if _, err := file.Seek(valid, io.SeekStart); err != nil {
		file.Close()
		return nil, err
	}
	return &FrameLog{path: path, file: file, offset: valid, sequence: seq}, nil
}

func RepairFrameLog(path string) (int64, error) {
	file, err := os.OpenFile(path, os.O_RDWR, 0o640)
	if err != nil {
		return 0, err
	}
	defer file.Close()
	_, valid, scanErr := scanFrames(file)
	if scanErr == nil {
		return valid, nil
	}
	if err := file.Truncate(valid); err != nil {
		return valid, err
	}
	if err := file.Sync(); err != nil {
		return valid, err
	}
	return valid, nil
}

// Append writes one frame and fsyncs it before returning. Its returned End is
// the byte boundary a caller may record as durably appended; effects derived
// from the frame must be applied and watermarked before that boundary is
// treated as committed.
func (l *FrameLog) Append(kind FrameType, value any) (LogPosition, error) {
	payload, err := json.Marshal(value)
	if err != nil {
		return LogPosition{}, err
	}
	if len(payload) > maxFramePayload {
		return LogPosition{}, fmt.Errorf("frame payload is %d bytes, maximum is %d", len(payload), maxFramePayload)
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	sequence := l.sequence + 1
	encoded := encodeFrame(kind, sequence, payload)
	start := l.offset
	written, err := l.file.Write(encoded)
	if err == nil && written != len(encoded) {
		err = io.ErrShortWrite
	}
	if err == nil {
		err = l.file.Sync()
	}
	if err != nil {
		// Leave the log at a clean frame boundary so the running process does
		// not append after a half-written frame. If the rollback itself fails,
		// poison the log: no further append may proceed until reopened.
		if rollbackErr := l.truncateLocked(start); rollbackErr != nil {
			l.poisoned = rollbackErr
		}
		return LogPosition{}, err
	}
	l.offset += int64(written)
	l.sequence = sequence
	digest := sha256.Sum256(encoded)
	return LogPosition{Offset: start, End: start + int64(written), Sequence: sequence, Digest: fmt.Sprintf("%x", digest[:])}, nil
}

func encodeFrame(kind FrameType, sequence uint64, payload []byte) []byte {
	header := make([]byte, frameHeaderSize)
	copy(header[0:4], frameMagic[:])
	header[4] = frameVersion
	header[5] = byte(kind)
	binary.BigEndian.PutUint64(header[6:14], sequence)
	binary.BigEndian.PutUint32(header[14:18], uint32(len(payload)))
	checksum := crc32.Checksum(payload, crc32.MakeTable(crc32.Castagnoli))
	binary.BigEndian.PutUint32(header[18:22], checksum)
	return append(header, payload...)
}

func scanFrames(file *os.File) ([]Frame, int64, error) {
	if _, err := file.Seek(0, io.SeekStart); err != nil {
		return nil, 0, err
	}
	reader := bufio.NewReader(file)
	var frames []Frame
	var offset int64
	var prior uint64
	for {
		header := make([]byte, frameHeaderSize)
		read, err := io.ReadFull(reader, header)
		if errors.Is(err, io.EOF) && read == 0 {
			return frames, offset, nil
		}
		if err != nil {
			return frames, offset, fmt.Errorf("frame header at %d: %w", offset, err)
		}
		if !bytes.Equal(header[0:4], frameMagic[:]) {
			return frames, offset, fmt.Errorf("invalid frame magic at %d", offset)
		}
		version := header[4]
		if version != frameVersion {
			return frames, offset, fmt.Errorf("unsupported frame version %d at %d", version, offset)
		}
		sequence := binary.BigEndian.Uint64(header[6:14])
		if sequence != prior+1 {
			return frames, offset, fmt.Errorf("frame sequence %d follows %d", sequence, prior)
		}
		length := binary.BigEndian.Uint32(header[14:18])
		if length > maxFramePayload {
			return frames, offset, fmt.Errorf("frame payload length %d exceeds limit", length)
		}
		payload := make([]byte, length)
		if _, err := io.ReadFull(reader, payload); err != nil {
			return frames, offset, fmt.Errorf("frame payload at %d: %w", offset, err)
		}
		checksum := binary.BigEndian.Uint32(header[18:22])
		actual := crc32.Checksum(payload, crc32.MakeTable(crc32.Castagnoli))
		if checksum != actual {
			return frames, offset, fmt.Errorf("frame checksum mismatch at %d", offset)
		}
		frames = append(frames, Frame{Offset: offset, Version: version, Type: FrameType(header[5]), Sequence: sequence, Payload: payload, Checksum: checksum})
		prior = sequence
		offset += int64(frameHeaderSize) + int64(length)
	}
}

func ReadFrames(path string, fromOffset int64) ([]Frame, int64, error) {
	file, err := os.Open(path)
	if err != nil {
		return nil, 0, err
	}
	defer file.Close()
	frames, valid, scanErr := scanFrames(file)
	if scanErr != nil {
		return frames, valid, scanErr
	}
	if fromOffset <= 0 {
		return frames, valid, nil
	}
	idx := 0
	for idx < len(frames) && frames[idx].Offset < fromOffset {
		idx++
	}
	return append([]Frame(nil), frames[idx:]...), valid, nil
}

func (l *FrameLog) Position() LogPosition {
	l.mu.Lock()
	defer l.mu.Unlock()
	return LogPosition{Offset: l.offset, End: l.offset, Sequence: l.sequence}
}

func (l *FrameLog) Close() error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.file == nil {
		return nil
	}
	err := l.file.Close()
	l.file = nil
	return err
}
