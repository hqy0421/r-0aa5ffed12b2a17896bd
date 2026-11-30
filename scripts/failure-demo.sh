#!/usr/bin/env bash
set -euo pipefail

root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$root"
go test ./service -run 'TestCrashAfterLogAppendReplaysOnlyMissingEndpoints|TestRetryWithoutRestartResumesOnlyUnappliedEndpoints|TestDifferentBatchDoesNotSkipUnappliedFrames|TestEveryFaultPointRecoversToTheSameMetric|TestCheckpointNeverAdvancesPastUnappliedLog|TestCorruptTailBlocksStartupAndPreservesOffset|TestCheckpointRestartIsExact|TestRecoveryRejectsCheckpointBeyondLogEnd' -count=1 -v
go test ./sampler -run 'TestFrameLogDetectsAndRepairsTruncatedTail|TestFrameLogRejectsChecksumMutation|TestOpenFrameLogReportsValidOffsetOnCorruptTail|TestOpenFrameLogReportChecksumMismatchAsCorruptTail|TestWatermarkNeverMovesBackwards|TestResolveDoesNotAdvanceStateSoRetriesAreReplayable' -count=1 -v
