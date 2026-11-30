package sampler

import (
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"metricferry/identity"
)

func testReceiverDeps(t *testing.T) (*identity.Registry, *ClockSet) {
	t.Helper()
	base := time.Now().UTC().Add(-time.Minute).Truncate(time.Second)
	registry := identity.NewRegistry()
	if _, _, err := registry.Register(identity.Instance{
		Key:       identity.InstanceKey{Node: "node-a", CgroupID: 7, Generation: 1},
		Name:      "app",
		StartedAt: base,
		Workload:  identity.WorkloadRef{Namespace: "prod", PodUID: "pod", ControllerUID: "ctl", ContainerName: "app"},
	}); err != nil {
		t.Fatal(err)
	}
	clocks := NewClockSet(250, 2*time.Minute)
	if _, err := clocks.Add(ClockAnchor{Node: "node-a", Epoch: 1, NodeTime: base, ClusterTime: base, Uncertainty: time.Millisecond}); err != nil {
		t.Fatal(err)
	}
	return registry, clocks
}

func testBatch(t *testing.T, firstSeq, lastSeq uint64) Batch {
	t.Helper()
	base := time.Now().UTC().Add(-time.Minute).Truncate(time.Second)
	var samples []RawSample
	for seq := firstSeq; seq <= lastSeq; seq++ {
		samples = append(samples, RawSample{
			Node: "node-a", CgroupID: 7, ObservedAt: base.Add(time.Duration(seq-1) * time.Second),
			ReceivedAt: base.Add(time.Duration(seq-1) * time.Second), CPUUsageNanos: seq,
			MemoryBytes: 1024, WorkingSetBytes: 800, Sequence: seq, BatchID: "b1", ClockAnchorEpoch: 1,
		})
	}
	return Batch{Node: "node-a", ID: "b1", FirstSeq: firstSeq, LastSeq: lastSeq, Samples: samples, Final: true}
}

func TestOpenFrameLogReportsValidOffsetOnCorruptTail(t *testing.T) {
	path := filepath.Join(t.TempDir(), "samples.mfr")
	log, err := OpenFrameLog(path)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := log.Append(FrameClock, map[string]any{"epoch": 1}); err != nil {
		t.Fatal(err)
	}
	valid := log.Position().Offset
	if err := log.Close(); err != nil {
		t.Fatal(err)
	}
	file, err := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0o640)
	if err != nil {
		t.Fatal(err)
	}
	// A valid header with a payload that stops short of its declared length.
	_, err = file.Write(encodeFrame(FrameSample, 2, make([]byte, 128))[:frameHeaderSize+8])
	if err != nil {
		t.Fatal(err)
	}
	file.Close()

	_, err = OpenFrameLog(path)
	if err == nil {
		t.Fatal("expected a corrupt tail error")
	}
	var corrupt *CorruptTailError
	if !errors.As(err, &corrupt) {
		t.Fatalf("expected CorruptTailError, got %T: %v", err, err)
	}
	if corrupt.ValidOffset != valid {
		t.Fatalf("valid offset %d, want %d", corrupt.ValidOffset, valid)
	}
}

func TestOpenFrameLogReportChecksumMismatchAsCorruptTail(t *testing.T) {
	path := filepath.Join(t.TempDir(), "samples.mfr")
	log, err := OpenFrameLog(path)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := log.Append(FrameSample, map[string]any{"value": "original"}); err != nil {
		t.Fatal(err)
	}
	if err := log.Close(); err != nil {
		t.Fatal(err)
	}
	payload, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	payload[len(payload)-2] ^= 0xff
	if err := os.WriteFile(path, payload, 0o640); err != nil {
		t.Fatal(err)
	}
	_, err = OpenFrameLog(path)
	var corrupt *CorruptTailError
	if !errors.As(err, &corrupt) {
		t.Fatalf("expected CorruptTailError, got %T: %v", err, err)
	}
	if corrupt.ValidOffset != 0 {
		t.Fatalf("valid offset %d, want 0", corrupt.ValidOffset)
	}
}

func TestWatermarkNeverMovesBackwards(t *testing.T) {
	dir := t.TempDir()
	if err := SaveWatermark(dir, Watermark{Offset: 100, Sequence: 5}); err != nil {
		t.Fatal(err)
	}
	loaded, ok, err := LoadWatermark(dir)
	if err != nil || !ok {
		t.Fatalf("ok=%v err=%v", ok, err)
	}
	if loaded.Offset != 100 || loaded.Sequence != 5 {
		t.Fatalf("unexpected watermark %#v", loaded)
	}
	if err := SaveWatermark(dir, Watermark{Offset: 50, Sequence: 4}); err == nil {
		t.Fatal("expected refusal to move the watermark backwards")
	}
	if err := SaveWatermark(dir, Watermark{Offset: 150, Sequence: 6}); err != nil {
		t.Fatal(err)
	}
	loaded, _, err = LoadWatermark(dir)
	if err != nil {
		t.Fatal(err)
	}
	if loaded.Offset != 150 {
		t.Fatalf("watermark offset %d, want 150", loaded.Offset)
	}
}

func TestResolveDoesNotAdvanceStateSoRetriesAreReplayable(t *testing.T) {
	registry, clocks := testReceiverDeps(t)
	receiver := NewReceiver(registry, clocks)
	b := testBatch(t, 1, 2)
	first := receiver.Resolve(b)
	if len(first.Accepted) != 2 {
		t.Fatalf("expected two accepted samples, got %d", len(first.Accepted))
	}
	// A resolve that is never committed must not make a retry look duplicate.
	second := receiver.Resolve(b)
	if second.Duplicate != 0 || len(second.Accepted) != 2 {
		t.Fatalf("uncommitted resolve suppressed retry: %#v", second)
	}
	receiver.Commit(second.Accepted)
	third := receiver.Resolve(b)
	if third.Duplicate != 2 {
		t.Fatalf("committed samples were not deduplicated: %#v", third)
	}
}
