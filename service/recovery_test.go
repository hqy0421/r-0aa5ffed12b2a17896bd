package service

import (
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"metricferry/aggregate"
	"metricferry/history"
	"metricferry/identity"
	"metricferry/sampler"
)

// oomBatch builds a batch whose samples carry increasing OOM counters so a
// duplicated interval would visibly double-count OOM events.
func oomBatch(base time.Time, id string, firstSeq uint64, cpu []uint64, oom []uint64) sampler.Batch {
	samples := make([]sampler.RawSample, len(cpu))
	for i := range cpu {
		seq := firstSeq + uint64(i)
		samples[i] = sampler.RawSample{
			Node: "node-a", CgroupID: 55,
			ObservedAt: base.Add(time.Duration(seq-1) * time.Second), ReceivedAt: base.Add(time.Duration(seq-1) * time.Second),
			CPUUsageNanos: cpu[i], MemoryBytes: 1024 + seq, WorkingSetBytes: 800, OOMEvents: oom[i],
			Sequence: seq, BatchID: id, ClockAnchorEpoch: 1,
		}
	}
	return sampler.Batch{Node: "node-a", ID: id, FirstSeq: firstSeq, LastSeq: firstSeq + uint64(len(cpu)) - 1, Samples: samples, Final: true}
}

func openService(t *testing.T, dir string) *Service {
	t.Helper()
	svc, err := Open(DefaultConfig(dir))
	if err != nil {
		t.Fatalf("open service: %v", err)
	}
	t.Cleanup(func() { svc.Close() })
	return svc
}

func seedClockAndInstance(t *testing.T, svc *Service, base time.Time) {
	t.Helper()
	if err := svc.AddClock(sampler.ClockAnchor{Node: "node-a", Epoch: 1, NodeTime: base, ClusterTime: base, Uncertainty: time.Millisecond}); err != nil {
		t.Fatal(err)
	}
	if _, err := svc.RegisterInstance(identity.Instance{
		Key: identity.InstanceKey{Node: "node-a", CgroupID: 55, Generation: 1}, Name: "app", StartedAt: base,
		Workload: identity.WorkloadRef{Namespace: "prod", PodUID: "pod-a", PodName: "app-1", ControllerUID: "ctl-a", ControllerName: "deploy", ContainerName: "app"},
	}); err != nil {
		t.Fatal(err)
	}
}

// TestCrashAfterLogAppendReplaysOnlyMissingEndpoints crashes after a frame is
// durable but before its effects are applied, restarts, and asserts:
//   - recovery applies exactly the durable-but-unapplied suffix,
//   - resending the same batch is idempotent (no re-append, no doubled CPU/OOM),
//   - the resulting metric matches an uninterrupted run.
func TestCrashAfterLogAppendReplaysOnlyMissingEndpoints(t *testing.T) {
	dir := t.TempDir()
	base := time.Now().UTC().Add(-time.Minute).Truncate(time.Second)

	svc := openService(t, dir)
	seedClockAndInstance(t, svc, base)

	// Crash after appending the second accepted sample; the third is never
	// durable. Seed OOM counters so duplicate application would be visible.
	cpus := []uint64{0, uint64(time.Second), uint64(2 * time.Second)}
	ooms := []uint64{0, 1, 2}
	svc.Faults.Arm(FaultAfterLogAppend, 2)
	report, err := svc.Ingest(oomBatch(base, "b1", 1, cpus, ooms))
	if !errors.Is(err, ErrInjected) {
		t.Fatalf("expected injected fault, got %v", err)
	}
	if report.Committed {
		t.Fatal("report claimed commit despite fault")
	}
	// The first endpoint was applied and watermarked; the second was appended
	// but not applied. Close without a checkpoint to force replay.
	framesBefore, err := svc.InspectLog()
	if err != nil {
		t.Fatal(err)
	}
	if err := svc.Close(); err != nil {
		t.Fatal(err)
	}

	// Restart. Recovery must replay the unapplied suffix from the watermark.
	restarted := openService(t, dir)
	report2, err := restarted.Recover()
	if err != nil {
		t.Fatalf("recover: %v", err)
	}
	if report2.FramesApplied == 0 {
		t.Fatalf("recovery applied no frames: %#v", report2)
	}

	// Querying before resending must show the replayed interval, not a gap.
	result, err := restarted.Query(aggregate.Query{Kind: aggregate.QueryController, UID: "ctl-a", Start: base, End: base.Add(time.Second), MinCoverage: 1})
	if err != nil {
		t.Fatal(err)
	}
	if result.CPUUsageNanos != uint64(time.Second) {
		t.Fatalf("replayed cpu usage %d, want %d", result.CPUUsageNanos, time.Second)
	}

	// Resending the identical batch must only complete the endpoint that never
	// became durable. The already-durable endpoints must not be appended twice.
	framesPreRetry, err := restarted.InspectLog()
	if err != nil {
		t.Fatal(err)
	}
	ingested, err := restarted.Ingest(oomBatch(base, "b1", 1, cpus, ooms))
	if err != nil {
		t.Fatalf("retry ingest: %v", err)
	}
	if ingested.Batch.LastAccepted != 3 {
		t.Fatalf("retry did not accept the missing endpoint: %#v", ingested.Batch)
	}
	framesPostRetry, err := restarted.InspectLog()
	if err != nil {
		t.Fatal(err)
	}
	if got, want := len(framesPostRetry), len(framesPreRetry)+1; got != want {
		t.Fatalf("retry appended %d frames, want %d (only the missing endpoint)", got-len(framesPreRetry), want-len(framesPreRetry))
	}
	if len(framesPostRetry) != len(framesBefore)+1 {
		t.Fatalf("log length changed across recovery: before=%d after=%d", len(framesBefore), len(framesPostRetry))
	}
	// Full window must equal a clean run: two reliable intervals, and OOM must
	// not be double-counted.
	after, err := restarted.Query(aggregate.Query{Kind: aggregate.QueryController, UID: "ctl-a", Start: base, End: base.Add(2 * time.Second), MinCoverage: 1})
	if err != nil {
		t.Fatal(err)
	}
	if after.CPUUsageNanos != uint64(2*time.Second) {
		t.Fatalf("cpu usage doubled or lost: %d, want %d", after.CPUUsageNanos, 2*time.Second)
	}
	if after.OOMEvents != 2 {
		t.Fatalf("oom events doubled or lost: %d, want 2", after.OOMEvents)
	}
}

// TestRetryWithoutRestartResumesOnlyUnappliedEndpoints drives the in-process
// resume path: the same batch is retried after an injected fault, and the
// already-durable-but-unapplied endpoint must be applied exactly once.
func TestRetryWithoutRestartResumesOnlyUnappliedEndpoints(t *testing.T) {
	dir := t.TempDir()
	base := time.Now().UTC().Add(-time.Minute).Truncate(time.Second)
	svc := openService(t, dir)
	seedClockAndInstance(t, svc, base)

	svc.Faults.Arm(FaultBeforeDeltaApply, 2)
	_, err := svc.Ingest(oomBatch(base, "b1", 1, []uint64{0, uint64(time.Second), uint64(2 * time.Second)}, []uint64{0, 1, 3}))
	if !errors.Is(err, ErrInjected) {
		t.Fatalf("expected injected fault, got %v", err)
	}
	framesAfterFault, err := svc.InspectLog()
	if err != nil {
		t.Fatal(err)
	}

	report, err := svc.Ingest(oomBatch(base, "b1", 1, []uint64{0, uint64(time.Second), uint64(2 * time.Second)}, []uint64{0, 1, 3}))
	if err != nil {
		t.Fatalf("retry: %v", err)
	}
	if !report.Resumed {
		t.Fatal("retry did not report resuming pending frames")
	}
	framesAfterRetry, err := svc.InspectLog()
	if err != nil {
		t.Fatal(err)
	}
	if len(framesAfterRetry) != len(framesAfterFault) {
		t.Fatalf("retry appended frames: fault=%d retry=%d", len(framesAfterFault), len(framesAfterRetry))
	}
	result, err := svc.Query(aggregate.Query{Kind: aggregate.QueryController, UID: "ctl-a", Start: base, End: base.Add(2 * time.Second), MinCoverage: 1})
	if err != nil {
		t.Fatal(err)
	}
	if result.CPUUsageNanos != uint64(2*time.Second) {
		t.Fatalf("cpu usage %d, want %d", result.CPUUsageNanos, 2*time.Second)
	}
	if result.OOMEvents != 3 {
		t.Fatalf("oom events %d, want 3", result.OOMEvents)
	}
}

// TestDifferentBatchDoesNotSkipUnappliedFrames injects a fault in batch A,
// then sends a different batch B. Batch B must first complete A's unapplied
// frames; otherwise its watermark advance would skip them forever.
func TestDifferentBatchDoesNotSkipUnappliedFrames(t *testing.T) {
	dir := t.TempDir()
	base := time.Now().UTC().Add(-time.Minute).Truncate(time.Second)
	svc := openService(t, dir)
	seedClockAndInstance(t, svc, base)

	// Batch A: sequences 1-3. Crash before applying the third sample.
	svc.Faults.Arm(FaultBeforeDeltaApply, 3)
	_, err := svc.Ingest(oomBatch(base, "a", 1, []uint64{0, uint64(time.Second), uint64(2 * time.Second)}, []uint64{0, 0, 0}))
	if !errors.Is(err, ErrInjected) {
		t.Fatalf("expected injected fault, got %v", err)
	}

	// Batch B: sequences 4-5 with a different batch id.
	report, err := svc.Ingest(oomBatch(base, "b", 4, []uint64{uint64(3 * time.Second), uint64(4 * time.Second)}, []uint64{0, 0}))
	if err != nil {
		t.Fatal(err)
	}
	if !report.Resumed {
		t.Fatal("batch B did not report completing pending frames from batch A")
	}

	// The whole window must be accounted for even though batch A never returned
	// a committed report: 1->2, 2->3, 3->4, 4->5.
	result, err := svc.Query(aggregate.Query{Kind: aggregate.QueryController, UID: "ctl-a", Start: base, End: base.Add(4 * time.Second), MinCoverage: 1})
	if err != nil {
		t.Fatal(err)
	}
	if result.CPUUsageNanos != uint64(4*time.Second) {
		t.Fatalf("cpu usage %d, want %d", result.CPUUsageNanos, 4*time.Second)
	}
	if result.Status != aggregate.StatusComplete {
		t.Fatalf("status %s, want complete (reasons %v)", result.Status, result.Reasons)
	}
}

// TestCheckpointRestartIsExact proves that taking a checkpoint after a clean
// ingest and restarting reproduces identical metrics without re-applying any
// sample-frame effects twice.
func TestCheckpointRestartIsExact(t *testing.T) {
	dir := t.TempDir()
	base := time.Now().UTC().Add(-time.Minute).Truncate(time.Second)
	svc := openService(t, dir)
	seedClockAndInstance(t, svc, base)
	if _, err := svc.Ingest(oomBatch(base, "b1", 1, []uint64{0, uint64(time.Second), uint64(2 * time.Second)}, []uint64{0, 1, 2})); err != nil {
		t.Fatal(err)
	}
	before, err := svc.Query(aggregate.Query{Kind: aggregate.QueryController, UID: "ctl-a", Start: base, End: base.Add(2 * time.Second), MinCoverage: 1})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := svc.Checkpoint(); err != nil {
		t.Fatal(err)
	}
	if err := svc.Close(); err != nil {
		t.Fatal(err)
	}

	restarted := openService(t, dir)
	after, err := restarted.Query(aggregate.Query{Kind: aggregate.QueryController, UID: "ctl-a", Start: base, End: base.Add(2 * time.Second), MinCoverage: 1})
	if err != nil {
		t.Fatal(err)
	}
	if after.CPUUsageNanos != before.CPUUsageNanos || after.OOMEvents != before.OOMEvents || after.Status != before.Status {
		t.Fatalf("restart changed metrics: before %#v after %#v", before, after)
	}
}

// TestEveryFaultPointRecoversToTheSameMetric injects a crash at each defined
// point in the append/apply chain, restarts, completes the batch, and asserts
// the metric equals an uninterrupted run. This exercises the "any frame that
// lands, then interrupt" requirement across the whole chain.
func TestEveryFaultPointRecoversToTheSameMetric(t *testing.T) {
	points := []string{FaultAfterLogAppend, FaultBeforeDeltaApply, FaultAfterAggregateApply}
	base := time.Now().UTC().Add(-time.Minute).Truncate(time.Second)

	for _, point := range points {
		t.Run(point, func(t *testing.T) {
			dir := t.TempDir()
			svc := openService(t, dir)
			seedClockAndInstance(t, svc, base)
			cpus := []uint64{0, uint64(time.Second), uint64(2 * time.Second), uint64(3 * time.Second)}
			ooms := []uint64{0, 1, 1, 4}

			svc.Faults.Arm(point, 2)
			if _, err := svc.Ingest(oomBatch(base, "b1", 1, cpus, ooms)); !errors.Is(err, ErrInjected) {
				t.Fatalf("expected injected fault at %s, got %v", point, err)
			}
			if err := svc.Close(); err != nil {
				t.Fatal(err)
			}

			restarted := openService(t, dir)
			// Resend the full batch; the durable prefix must not be duplicated.
			if _, err := restarted.Ingest(oomBatch(base, "b1", 1, cpus, ooms)); err != nil {
				t.Fatalf("retry after %s: %v", point, err)
			}
			result, err := restarted.Query(aggregate.Query{Kind: aggregate.QueryController, UID: "ctl-a", Start: base, End: base.Add(3 * time.Second), MinCoverage: 1})
			if err != nil {
				t.Fatal(err)
			}
			if result.CPUUsageNanos != uint64(3*time.Second) {
				t.Fatalf("%s: cpu usage %d, want %d", point, result.CPUUsageNanos, 3*time.Second)
			}
			if result.OOMEvents != 4 {
				t.Fatalf("%s: oom events %d, want 4", point, result.OOMEvents)
			}
			if result.Status != aggregate.StatusComplete {
				t.Fatalf("%s: status %s (%v)", point, result.Status, result.Reasons)
			}
		})
	}
}

// TestCheckpointNeverAdvancesPastUnappliedLog proves the checkpoint's committed
// offset stays at the applied watermark even though a later frame is durable.
func TestCheckpointNeverAdvancesPastUnappliedLog(t *testing.T) {
	dir := t.TempDir()
	base := time.Now().UTC().Add(-time.Minute).Truncate(time.Second)
	svc := openService(t, dir)
	seedClockAndInstance(t, svc, base)

	svc.Faults.Arm(FaultBeforeDeltaApply, 3)
	_, err := svc.Ingest(oomBatch(base, "b1", 1, []uint64{0, uint64(time.Second), uint64(2 * time.Second)}, []uint64{0, 0, 0}))
	if !errors.Is(err, ErrInjected) {
		t.Fatalf("expected injected fault, got %v", err)
	}
	manifest, err := svc.Checkpoint()
	if err != nil {
		t.Fatal(err)
	}
	_ = manifest

	stored, _, err := svc.History.Load()
	if err != nil {
		t.Fatal(err)
	}
	if stored.CommittedOffset != svc.applied.Offset {
		t.Fatalf("checkpoint offset %d does not match applied watermark %d", stored.CommittedOffset, svc.applied.Offset)
	}
	if stored.CommittedOffset >= svc.Log.Position().Offset {
		t.Fatalf("checkpoint offset %d advanced past unapplied log end %d", stored.CommittedOffset, svc.Log.Position().Offset)
	}
}

// TestRecoveryRejectsCheckpointBeyondLogEnd proves a checkpoint whose committed
// offset exceeds the verified log end fails startup instead of fabricating an
// applied prefix over data that is not there.
func TestRecoveryRejectsCheckpointBeyondLogEnd(t *testing.T) {
	dir := t.TempDir()
	base := time.Now().UTC().Add(-time.Minute).Truncate(time.Second)
	svc := openService(t, dir)
	seedClockAndInstance(t, svc, base)
	if _, err := svc.Ingest(oomBatch(base, "b1", 1, []uint64{0, uint64(time.Second)}, []uint64{0, 0})); err != nil {
		t.Fatal(err)
	}
	if _, err := svc.Checkpoint(); err != nil {
		t.Fatal(err)
	}
	// Corrupt the stored checkpoint so it claims more committed bytes than the
	// log holds, simulating an inconsistent snapshot.
	stored, manifest, err := svc.History.Load()
	if err != nil {
		t.Fatal(err)
	}
	stored.CommittedOffset += 1 << 20
	if err := svc.Close(); err != nil {
		t.Fatal(err)
	}
	overwriteCheckpoint(t, dir, manifest, stored)

	if _, err := Open(DefaultConfig(dir)); err == nil {
		t.Fatal("open accepted a checkpoint beyond the verified log end")
	}
}

func overwriteCheckpoint(t *testing.T, dir string, manifest history.Manifest, checkpoint history.Checkpoint) {
	t.Helper()
	payload, err := json.MarshalIndent(checkpoint, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	payload = append(payload, '\n')
	path := filepath.Join(dir, "state", filepath.FromSlash(manifest.File))
	if err := os.WriteFile(path, payload, 0o640); err != nil {
		t.Fatal(err)
	}
	manifest.Size = int64(len(payload))
	manifest.SHA256 = fmt.Sprintf("%x", sha256.Sum256(payload))
	manifestPayload, err := json.MarshalIndent(manifest, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "state", "CURRENT.json"), append(manifestPayload, '\n'), 0o640); err != nil {
		t.Fatal(err)
	}
}

// opening the service and that the reported valid offset equals the durable
// watermark prefix, not the damaged length.
func TestCorruptTailBlocksStartupAndPreservesOffset(t *testing.T) {
	dir := t.TempDir()
	base := time.Now().UTC().Add(-time.Minute).Truncate(time.Second)
	svc := openService(t, dir)
	seedClockAndInstance(t, svc, base)
	if _, err := svc.Ingest(oomBatch(base, "b1", 1, []uint64{0, uint64(time.Second)}, []uint64{0, 0})); err != nil {
		t.Fatal(err)
	}
	valid := svc.Log.Position().Offset
	if err := svc.Close(); err != nil {
		t.Fatal(err)
	}

	logPath := filepath.Join(dir, "samples.mfr")
	file, err := os.OpenFile(logPath, os.O_APPEND|os.O_WRONLY, 0o640)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := file.Write([]byte("MFR2\x02\x00\x00\x00")); err != nil {
		t.Fatal(err)
	}
	file.Close()

	_, err = Open(DefaultConfig(dir))
	if err == nil {
		t.Fatal("open succeeded on a corrupt log tail")
	}
	var corrupt *sampler.CorruptTailError
	if !errors.As(err, &corrupt) {
		t.Fatalf("expected CorruptTailError, got %T: %v", err, err)
	}
	if corrupt.ValidOffset != valid {
		t.Fatalf("valid offset %d, want %d", corrupt.ValidOffset, valid)
	}

	// An explicit repair truncates only to the verified frame boundary, after
	// which startup succeeds and the applied state is intact.
	repaired, err := sampler.RepairFrameLog(logPath)
	if err != nil {
		t.Fatal(err)
	}
	if repaired != valid {
		t.Fatalf("repaired to %d, want %d", repaired, valid)
	}
	reopened := openService(t, dir)
	result, err := reopened.Query(aggregate.Query{Kind: aggregate.QueryController, UID: "ctl-a", Start: base, End: base.Add(time.Second), MinCoverage: 1})
	if err != nil {
		t.Fatal(err)
	}
	if result.CPUUsageNanos != uint64(time.Second) {
		t.Fatalf("cpu usage after repair %d, want %d", result.CPUUsageNanos, time.Second)
	}
}
