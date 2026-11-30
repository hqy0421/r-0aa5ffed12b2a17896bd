package service

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"time"

	"metricferry/aggregate"
	"metricferry/delta"
	"metricferry/history"
	"metricferry/identity"
	"metricferry/sampler"
)

type Config struct {
	DataDir             string
	MaxClockDriftPPM    float64
	MaxClockExtrapolate time.Duration
	DeltaPolicy         delta.Policy
	Retention           time.Duration
}

func DefaultConfig(dir string) Config {
	return Config{
		DataDir: dir, MaxClockDriftPPM: 250, MaxClockExtrapolate: 2 * time.Minute,
		DeltaPolicy: delta.DefaultPolicy(), Retention: 24 * time.Hour,
	}
}

type Service struct {
	mu        sync.Mutex
	config    Config
	Registry  *identity.Registry
	Clocks    *sampler.ClockSet
	Receiver  *sampler.Receiver
	Delta     *delta.Engine
	Aggregate *aggregate.Engine
	History   *history.Store
	Catalog   *history.Catalog
	Log       *sampler.FrameLog
	Faults    *FaultController
	revision  uint64
	retention time.Time
	// applied is the durable prefix of the frame log whose effects have been
	// applied. It is the authority for what a restart may skip.
	applied sampler.Watermark
	// pending holds samples whose frames are durable but whose effects are not
	// yet part of the applied watermark. Resuming the same batch in-process
	// skips the append and only redoes the missing apply, so CPU and OOM deltas
	// are never counted twice.
	pending map[string]*pendingFrame
	closed  bool
}

type pendingFrame struct {
	sample   sampler.Sample
	position sampler.LogPosition
	applied  bool
	decision delta.Decision
}

func Open(config Config) (*Service, error) {
	if config.DataDir == "" {
		return nil, errors.New("data directory is required")
	}
	if config.DeltaPolicy.MaxGap == 0 {
		config.DeltaPolicy = delta.DefaultPolicy()
	}
	if config.Retention <= 0 {
		config.Retention = 24 * time.Hour
	}
	if err := os.MkdirAll(config.DataDir, 0o750); err != nil {
		return nil, err
	}
	registry := identity.NewRegistry()
	clocks := sampler.NewClockSet(config.MaxClockDriftPPM, config.MaxClockExtrapolate)
	receiver := sampler.NewReceiver(registry, clocks)
	deltas := delta.NewEngine(config.DeltaPolicy)
	aggregates := aggregate.NewEngine(registry)
	store, err := history.OpenStore(filepath.Join(config.DataDir, "state"))
	if err != nil {
		return nil, err
	}
	catalog, err := history.OpenCatalog(filepath.Join(config.DataDir, "state", "catalog.sqlite"))
	if err != nil {
		return nil, err
	}
	log, err := sampler.OpenFrameLog(filepath.Join(config.DataDir, "samples.mfr"))
	if err != nil {
		catalog.Close()
		return nil, err
	}
	watermark, _, err := sampler.LoadWatermark(config.DataDir)
	if err != nil {
		log.Close()
		catalog.Close()
		return nil, err
	}
	svc := &Service{
		config: config, Registry: registry, Clocks: clocks, Receiver: receiver,
		Delta: deltas, Aggregate: aggregates, History: store, Log: log,
		Catalog: catalog, Faults: NewFaultController(), retention: time.Now().UTC().Add(-config.Retention),
		applied: watermark, pending: make(map[string]*pendingFrame),
	}
	// Always reconcile the log with durable state, not only when a checkpoint
	// exists: a crash before the first checkpoint must still replay its frames.
	if _, err := svc.Recover(); err != nil {
		log.Close()
		catalog.Close()
		return nil, err
	}
	return svc, nil
}

func (s *Service) RegisterInstance(instance identity.Instance) (identity.Instance, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	in, created, err := s.Registry.Register(instance)
	if err != nil {
		return identity.Instance{}, err
	}
	if created {
		// Complete any durable-but-unapplied samples first: the identity frame
		// and the watermark advance below must not step over them.
		if err := s.flushPending(); err != nil {
			return identity.Instance{}, err
		}
		position, err := s.Log.Append(sampler.FrameIdentity, in)
		if err != nil {
			return identity.Instance{}, err
		}
		if err := s.Catalog.PutInstance(context.Background(), in); err != nil {
			return identity.Instance{}, err
		}
		if err := s.advanceWatermark(position); err != nil {
			return identity.Instance{}, err
		}
	}
	return in, nil
}

func (s *Service) AddClock(anchor sampler.ClockAnchor) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, err := s.Clocks.Add(anchor); err != nil {
		return err
	}
	if err := s.flushPending(); err != nil {
		return err
	}
	position, err := s.Log.Append(sampler.FrameClock, anchor)
	if err != nil {
		return err
	}
	return s.advanceWatermark(position)
}

// advanceWatermark durably records that every frame up to position has had its
// effects applied. It only moves forward and refuses to skip a frame.
func (s *Service) advanceWatermark(position sampler.LogPosition) error {
	next := sampler.Watermark{Offset: position.End, Sequence: position.Sequence}
	if next.Less(s.applied) {
		return fmt.Errorf("refusing to move applied watermark back from %d to %d", s.applied.Offset, next.Offset)
	}
	if err := sampler.SaveWatermark(s.config.DataDir, next); err != nil {
		return err
	}
	s.applied = next
	return nil
}

// flushPending applies every durable sample whose effects are not yet applied,
// in log order, then advances the watermark to the log end. Any code path that
// appends a non-sample frame must call it first: otherwise the watermark it
// advances would jump over the unapplied sample frames.
func (s *Service) flushPending() error {
	if len(s.pending) == 0 {
		return nil
	}
	ordered := make([]*pendingFrame, 0, len(s.pending))
	for _, frame := range s.pending {
		ordered = append(ordered, frame)
	}
	sort.Slice(ordered, func(i, j int) bool { return ordered[i].position.Offset < ordered[j].position.Offset })
	var committed []sampler.Sample
	for _, frame := range ordered {
		if !frame.applied {
			decision := s.Delta.Apply(frame.sample)
			frame.decision = decision
			if decision.Accepted && decision.Interval != nil {
				if _, err := s.Aggregate.Add(*decision.Interval); err != nil {
					return err
				}
				if _, err := s.Catalog.PutInterval(context.Background(), *decision.Interval); err != nil {
					return err
				}
			} else if decision.Advanced && decision.Reason != "" {
				s.Aggregate.NoteRejected(frame.sample.Instance)
				if err := s.Catalog.PutRejected(context.Background(), frame.sample.Instance, frame.sample.Raw.Sequence, string(decision.Reason), decision.Detail, frame.sample.ClusterTime); err != nil {
					return err
				}
			}
			frame.applied = true
		}
		committed = append(committed, frame.sample)
	}
	// Pending frames form exactly the log tail, so after applying all of them the
	// applied prefix is the log end. Advance the watermark before the receiver so
	// the frontier can never run ahead of durable applied state.
	if err := s.advanceWatermark(s.Log.Position()); err != nil {
		return err
	}
	s.Receiver.Commit(committed)
	for _, sample := range committed {
		delete(s.pending, sample.ID())
	}
	return nil
}

type IngestReport struct {
	Batch     sampler.BatchResult `json:"batch"`
	Intervals []delta.Decision    `json:"intervals"`
	LogStart  sampler.LogPosition `json:"log_start"`
	LogEnd    sampler.LogPosition `json:"log_end"`
	Committed bool                `json:"committed"`
	Resumed   bool                `json:"resumed"`
}

// Ingest commits a batch in three ordered phases:
//
//  1. append every accepted sample frame and fsync it;
//  2. apply delta and aggregate effects for frames not yet applied;
//  3. advance the durable applied watermark and the receiver frontier.
//
// The watermark never moves before an effect exists, and the receiver only
// advances after the watermark, so a crash at any point leaves state that a
// restart can reconcile by replaying from the watermark. Before a new batch is
// resolved, any frames left durable-but-unapplied by an interrupted attempt are
// completed first; a retry of the same batch therefore finds its already-
// durable endpoints applied exactly once and only appends the endpoints that
// never became durable, so CPU and OOM deltas are never double-counted.
func (s *Service) Ingest(batch sampler.Batch) (IngestReport, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return IngestReport{}, errors.New("service is closed")
	}
	// Invariant: whenever pending is non-empty, its frames form exactly the log
	// tail. Flushing here restores pending == empty and watermark == log end
	// before a new batch reads the frontier or appends.
	resumed := len(s.pending) > 0
	if err := s.flushPending(); err != nil {
		return IngestReport{}, err
	}
	before := s.Log.Position()
	result := s.Receiver.Resolve(batch)
	report := IngestReport{Batch: result, LogStart: before, Resumed: resumed}

	// Phase 1: make every accepted frame durable.
	samples := result.Accepted
	for _, sample := range samples {
		position, err := s.Log.Append(sampler.FrameSample, sample)
		if err != nil {
			return report, err
		}
		s.pending[sample.ID()] = &pendingFrame{sample: sample, position: position}
		if err := s.Faults.Hit(FaultAfterLogAppend); err != nil {
			return report, err
		}
	}

	// Phase 2: apply effects. Applying is idempotent at the delta and aggregate
	// layers: a duplicate endpoint yields a duplicate decision and a duplicate
	// interval Add is a no-op.
	for _, sample := range samples {
		frame := s.pending[sample.ID()]
		if frame == nil {
			continue
		}
		if err := s.Faults.Hit(FaultBeforeDeltaApply); err != nil {
			return report, err
		}
		decision := s.Delta.Apply(sample)
		frame.decision = decision
		report.Intervals = append(report.Intervals, decision)
		if decision.Accepted && decision.Interval != nil {
			if _, err := s.Aggregate.Add(*decision.Interval); err != nil {
				return report, err
			}
			if _, err := s.Catalog.PutInterval(context.Background(), *decision.Interval); err != nil {
				return report, err
			}
			if err := s.Faults.Hit(FaultAfterAggregateApply); err != nil {
				return report, err
			}
		} else if decision.Advanced && decision.Reason != "" {
			s.Aggregate.NoteRejected(sample.Instance)
			if err := s.Catalog.PutRejected(context.Background(), sample.Instance, sample.Raw.Sequence, string(decision.Reason), decision.Detail, sample.ClusterTime); err != nil {
				return report, err
			}
		}
		frame.applied = true
	}

	// Phase 3: every frame appended before this point has been applied, so the
	// applied prefix is exactly the current log end. Advance the watermark, then
	// the receiver frontier, then retire the pending frames.
	if err := s.advanceWatermark(s.Log.Position()); err != nil {
		return report, err
	}
	s.Receiver.Commit(samples)
	for _, sample := range samples {
		delete(s.pending, sample.ID())
	}
	report.LogEnd = s.Log.Position()
	report.Committed = true
	return report, nil
}

func (s *Service) Query(query aggregate.Query) (aggregate.Result, error) {
	if query.Start.Before(s.retention) {
		result := aggregate.Result{Kind: query.Kind, UID: query.UID, Start: query.Start, End: query.End, Status: aggregate.StatusInsufficient, Reasons: []string{"requested window begins before retained history"}, CalculatedAt: time.Now().UTC()}
		return result, nil
	}
	return s.Aggregate.Query(query)
}

func (s *Service) Checkpoint() (history.Manifest, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.Faults.Hit(FaultBeforeCheckpointSave); err != nil {
		return history.Manifest{}, err
	}
	// A checkpoint may only commit what has actually been applied. Complete any
	// durable-but-unapplied samples first, then record the applied watermark
	// (rather than the end of the log) so the checkpoint never claims a frame
	// whose effects are missing.
	if err := s.flushPending(); err != nil {
		return history.Manifest{}, err
	}
	s.revision++
	checkpoint := history.Checkpoint{
		Schema: history.CurrentSchema, Revision: s.revision, CreatedAt: time.Now().UTC(),
		CommittedOffset: s.applied.Offset, CommittedSeq: s.applied.Sequence,
		Identity: s.Registry.Snapshot(), Receiver: s.Receiver.Frontiers(), Delta: s.Delta.Frontiers(),
		Aggregate: s.Aggregate.Snapshot(), ClockAnchors: s.Clocks.Anchors(), RetentionStart: s.retention,
	}
	manifest, err := s.History.Save(checkpoint)
	if err != nil {
		s.revision--
		return history.Manifest{}, err
	}
	// The marker frame is appended after the checkpoint contract is durable. It
	// is not itself applied state; recovery treats it as an inert boundary.
	if _, err := s.Log.Append(sampler.FrameCheckpoint, manifest); err != nil {
		return manifest, err
	}
	return manifest, nil
}

// Recover rebuilds in-memory state so that, afterwards, exactly the durable
// applied prefix is reflected and every later durable frame is applied once.
// The checkpoint (when present) supplies the snapshot; replay then begins at its
// committed offset and re-applies every later frame through the log end, so the
// final state includes the whole durable prefix regardless of whether a
// checkpoint followed a batch. Any frame that cannot be decoded fails recovery
// instead of being skipped: a damaged tail must block startup and preserve the
// last valid offset.
func (s *Service) Recover() (history.RecoveryReport, error) {
	var report history.RecoveryReport
	registry := identity.NewRegistry()
	clocks := sampler.NewClockSet(s.config.MaxClockDriftPPM, s.config.MaxClockExtrapolate)
	receiver := sampler.NewReceiver(registry, clocks)
	deltas := delta.NewEngine(s.config.DeltaPolicy)
	aggregates := aggregate.NewEngine(registry)
	start := sampler.Watermark{}

	if s.History.HasCheckpoint() {
		checkpoint, _, err := s.History.Load()
		if err != nil {
			return report, err
		}
		report.CheckpointRevision = checkpoint.Revision
		report.CheckpointOffset = checkpoint.CommittedOffset
		if err := registry.Restore(checkpoint.Identity); err != nil {
			return report, err
		}
		for _, anchor := range checkpoint.ClockAnchors {
			if _, err := clocks.Add(anchor); err != nil {
				return report, err
			}
		}
		receiver.RestoreFrontiers(checkpoint.Receiver)
		if err := deltas.RestoreFrontiers(checkpoint.Delta); err != nil {
			return report, err
		}
		if err := aggregates.Restore(checkpoint.Aggregate); err != nil {
			return report, err
		}
		s.revision = checkpoint.Revision
		s.retention = checkpoint.RetentionStart
		start = sampler.Watermark{Offset: checkpoint.CommittedOffset, Sequence: checkpoint.CommittedSeq}
	}

	// The checkpoint is the only snapshot, so replay always begins at its
	// committed offset (or at byte zero when there is no checkpoint). The
	// watermark records what was already applied; if it is behind the
	// checkpoint, the checkpoint was written by an older build that recorded
	// the log end rather than the applied prefix. That is the one case we
	// cannot reconcile, so it is surfaced as a warning instead of being hidden.
	watermark, hasWatermark, err := sampler.LoadWatermark(s.config.DataDir)
	if err != nil {
		return report, err
	}
	if hasWatermark && watermark.Less(start) {
		report.Warnings = append(report.Warnings, fmt.Sprintf(
			"applied watermark %d is behind checkpoint %d; the checkpoint was published without a matching applied prefix",
			watermark.Offset, start.Offset))
	}
	s.applied = start

	logPath := filepath.Join(s.config.DataDir, "samples.mfr")
	frames, valid, readErr := sampler.ReadFrames(logPath, start.Offset)
	report.ValidLogBytes = valid
	if readErr != nil {
		// The last verified byte boundary is preserved for repair; startup fails.
		var corrupt *sampler.CorruptTailError
		if errors.As(readErr, &corrupt) {
			report.ValidLogBytes = corrupt.ValidOffset
		}
		return report, readErr
	}
	if start.Offset > valid {
		// The checkpoint claims a committed prefix the log no longer holds (for
		// example an over-eager truncation). Refuse to fabricate a watermark past
		// the verified log: that would silently bless data we cannot see.
		return report, fmt.Errorf("checkpoint committed offset %d is beyond verified log end %d", start.Offset, valid)
	}
	report.FramesRead = len(frames)

	seenSeq := start.Sequence
	for _, frame := range frames {
		if frame.Sequence < seenSeq {
			return report, fmt.Errorf("frame sequence %d is behind applied sequence %d", frame.Sequence, seenSeq)
		}
		if frame.Sequence <= seenSeq {
			report.DuplicateFrames++
			continue
		}
		if err := applyRecoveredFrame(receiver, registry, clocks, deltas, aggregates, frame); err != nil {
			return report, err
		}
		seenSeq = frame.Sequence
		report.FramesApplied++
	}
	appliedEnd := start.Offset
	if len(frames) > 0 {
		appliedEnd = frames[len(frames)-1].EndOffset()
	}
	report.AppliedSequence = seenSeq
	report.AppliedEnd = appliedEnd
	if err := sampler.SaveWatermark(s.config.DataDir, sampler.Watermark{Offset: appliedEnd, Sequence: seenSeq}); err != nil {
		return report, err
	}
	s.applied = sampler.Watermark{Offset: appliedEnd, Sequence: seenSeq}

	s.Registry = registry
	s.Clocks = clocks
	s.Receiver = receiver
	s.Delta = deltas
	s.Aggregate = aggregates
	s.pending = make(map[string]*pendingFrame)
	return report, nil
}

// applyRecoveredFrame applies one durable frame exactly once. Decode failures
// are fatal: recovery must not silently drop a record whose effects are
// therefore unrecoverable.
func applyRecoveredFrame(receiver *sampler.Receiver, registry *identity.Registry, clocks *sampler.ClockSet, deltas *delta.Engine, aggregates *aggregate.Engine, frame sampler.Frame) error {
	switch frame.Type {
	case sampler.FrameIdentity:
		var in identity.Instance
		if err := json.Unmarshal(frame.Payload, &in); err != nil {
			return fmt.Errorf("replay identity frame %d at offset %d: %w", frame.Sequence, frame.Offset, err)
		}
		if _, _, err := registry.Register(in); err != nil && !errors.Is(err, identity.ErrInstanceConflict) {
			return fmt.Errorf("replay identity frame %d: %w", frame.Sequence, err)
		}
	case sampler.FrameClock:
		var anchor sampler.ClockAnchor
		if err := json.Unmarshal(frame.Payload, &anchor); err != nil {
			return fmt.Errorf("replay clock frame %d at offset %d: %w", frame.Sequence, frame.Offset, err)
		}
		if _, err := clocks.Add(anchor); err != nil {
			return fmt.Errorf("replay clock frame %d: %w", frame.Sequence, err)
		}
	case sampler.FrameSample:
		var sample sampler.Sample
		if err := json.Unmarshal(frame.Payload, &sample); err != nil {
			return fmt.Errorf("replay sample frame %d at offset %d: %w", frame.Sequence, frame.Offset, err)
		}
		sample.Replay = true
		decision := deltas.Apply(sample)
		if decision.Accepted && decision.Interval != nil {
			if _, err := aggregates.Add(*decision.Interval); err != nil {
				return fmt.Errorf("replay sample frame %d: %w", frame.Sequence, err)
			}
		}
		// Keep the receiver frontier in step with replayed samples so a re-sent
		// batch is compared against the same committed frontier it saw before.
		receiver.Commit([]sampler.Sample{sample})
	case sampler.FrameCheckpoint:
		// Inert boundary marker; its manifest is already in history.
	default:
		return fmt.Errorf("replay frame %d at offset %d has unknown type %d", frame.Sequence, frame.Offset, frame.Type)
	}
	return nil
}

func (s *Service) Diagnostics() map[string]any {
	position := s.Log.Position()
	stats, statsErr := s.Catalog.Stats(context.Background())
	problems, verifyErr := s.Catalog.Verify(context.Background())
	return map[string]any{
		"identity_version":     s.Registry.Version(),
		"log_position":         position,
		"applied_watermark":    s.applied,
		"pending_frames":       len(s.pending),
		"receiver_frontiers":   s.Receiver.Frontiers(),
		"delta_frontiers":      s.Delta.Frontiers(),
		"quarantine":           s.Receiver.Quarantine(),
		"faults":               s.Faults.Snapshot(),
		"retention_start":      s.retention,
		"checkpoint_revision":  s.revision,
		"catalog":              stats,
		"catalog_stats_error":  errorText(statsErr),
		"catalog_problems":     problems,
		"catalog_verify_error": errorText(verifyErr),
	}
}

func errorText(err error) string {
	if err == nil {
		return ""
	}
	return err.Error()
}

func (s *Service) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil
	}
	s.closed = true
	logErr := s.Log.Close()
	catalogErr := s.Catalog.Close()
	if logErr != nil {
		return logErr
	}
	return catalogErr
}

func (s *Service) InspectLog() ([]sampler.Frame, error) {
	frames, _, err := sampler.ReadFrames(filepath.Join(s.config.DataDir, "samples.mfr"), 0)
	return frames, err
}

func (s *Service) MigrateLegacy(path string) (history.MigrationReport, error) {
	report, err := history.MigrateV1(path, history.RegistryLegacyResolver{Registry: s.Registry}, "v1")
	if err != nil {
		return report, err
	}
	if report.Quarantined > 0 {
		_, _ = s.History.WriteQuarantine("migration-v1.json", report)
	}
	return report, nil
}

func (s *Service) SetRetention(at time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if at.After(s.retention) {
		s.retention = at
	}
}

func (s *Service) Summary() string {
	diag := s.Diagnostics()
	keys := make([]string, 0, len(diag))
	for key := range diag {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	return fmt.Sprintf("MetricFerry data=%s revision=%d identity=%d keys=%v", s.config.DataDir, s.revision, s.Registry.Version(), keys)
}
