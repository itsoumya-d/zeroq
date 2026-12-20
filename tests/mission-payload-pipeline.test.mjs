import test from 'node:test';
import assert from 'node:assert/strict';
import {
  MissionBackpressureError,
  MissionPipelineError,
  MissionSinkError,
  evaluateMissionPipelineBenchmark,
  ingestMissionPayloadBatch,
} from '../dist/index.mjs';

const VALID_HASH = 'a'.repeat(64);
const DEFAULT_POLICY = {
  maxDriftMs: 250,
  maxLatencyMs: 5000,
  maxBufferFrames: 64,
  maxFrameBytes: 262144,
};

function makeFrame(overrides = {}) {
  return {
    frameId: 'frm-1',
    unitId: 'auv-01',
    missionId: 'msn-101',
    modality: 'sonar',
    timestampMs: 100_000,
    sequence: 1,
    depthMm: 45_200,
    payloadBytes: 4096,
    sha256Hex: VALID_HASH,
    ...overrides,
  };
}

test('Mission Payload Synchronization & Backpressure Pipeline', async (t) => {
  await t.test('1_normal_case: aligns multi-sensor frames, deduplicates replays, preserves conservation, and sinks once', async () => {
    const sunk = [];
    const frames = [
      makeFrame({ frameId: 'f1', modality: 'sonar', sequence: 1, timestampMs: 100_000 }),
      makeFrame({ frameId: 'f2', modality: 'optical', sequence: 1, timestampMs: 100_080 }),
      makeFrame({ frameId: 'f3', modality: 'acoustic_pos', sequence: 1, timestampMs: 100_120 }),
      makeFrame({ frameId: 'f4-dup', modality: 'sonar', sequence: 1, timestampMs: 100_010 }),
    ];
    const report = await ingestMissionPayloadBatch(frames, DEFAULT_POLICY, {
      nowMs: 102_000,
      syncSink: async (accepted) => {
        sunk.push(accepted.length);
      },
    });
    assert.equal(report.framesIn, 4);
    assert.equal(report.framesAccepted, 3);
    assert.equal(report.framesQuarantined, 1);
    assert.equal(report.duplicatesDropped, 1);
    assert.equal(report.alignedGroups, 1);
    assert.equal(report.conservationOk, true);
    assert.equal(report.acceptedByModality.sonar, 1);
    assert.equal(report.acceptedByModality.optical, 1);
    assert.equal(report.acceptedByModality.acoustic_pos, 1);
    assert.deepEqual(sunk, [3]);
    assert.match(report.syncDigest, /^[a-f0-9]{64}$/);
  });

  await t.test('2_empty_input: returns zeroed conservation report on [] and rejects non-array input', async () => {
    const empty = await ingestMissionPayloadBatch([], DEFAULT_POLICY, { nowMs: 100_000 });
    assert.equal(empty.framesIn, 0);
    assert.equal(empty.framesAccepted, 0);
    assert.equal(empty.framesQuarantined, 0);
    assert.equal(empty.conservationOk, true);
    await assert.rejects(() => ingestMissionPayloadBatch(null, DEFAULT_POLICY), MissionPipelineError);
  });

  await t.test('3_malformed_input: quarantines invalid sha256, unknown modality, and negative depth without throwing', async () => {
    const bad = [
      null,
      makeFrame({ frameId: 'b1', sha256Hex: 'not-hex' }),
      makeFrame({ frameId: 'b2', modality: 'lidar' }),
      makeFrame({ frameId: 'b3', depthMm: -50 }),
    ];
    const report = await ingestMissionPayloadBatch(bad, DEFAULT_POLICY, { nowMs: 102_000 });
    assert.equal(report.framesIn, 4);
    assert.equal(report.framesAccepted, 0);
    assert.equal(report.framesQuarantined, 4);
    assert.equal(report.conservationOk, true);
    assert.deepEqual(
      report.rejected.map((r) => r.reason),
      ['malformed_frame', 'invalid_sha256', 'unsupported_modality', 'invalid_depth']
    );
  });

  await t.test('4_boundary_values: enforces exact maxLatencyMs equality, exact maxFrameBytes equality, and backpressure limit', async () => {
    const frames = [
      makeFrame({ frameId: 'ok-lat', timestampMs: 95_000, sequence: 1, payloadBytes: 262144 }),
      makeFrame({ frameId: 'stale-lat', timestampMs: 94_999, sequence: 2, payloadBytes: 1024 }),
      makeFrame({ frameId: 'over-bytes', timestampMs: 99_000, sequence: 3, payloadBytes: 262145 }),
    ];
    const report = await ingestMissionPayloadBatch(frames, DEFAULT_POLICY, { nowMs: 100_000 });
    assert.equal(report.framesAccepted, 1);
    assert.equal(report.framesQuarantined, 2);
    assert.equal(report.rejected[0].reason, 'latency_budget_exceeded');
    assert.equal(report.rejected[1].reason, 'payload_size_exceeded');

    await assert.rejects(
      () => ingestMissionPayloadBatch([makeFrame(), makeFrame({ frameId: 'f2', sequence: 2 })], { ...DEFAULT_POLICY, maxBufferFrames: 1 }, { nowMs: 100_500 }),
      MissionBackpressureError
    );
  });

  await t.test('5_dependency_failure: wraps syncSink timeout into MissionSinkError, retains syncDigest, and redacts secrets', async () => {
    let caught;
    try {
      await ingestMissionPayloadBatch([makeFrame()], DEFAULT_POLICY, {
        nowMs: 101_000,
        syncSink: async () => {
          throw new Error('object-store upload timeout Bearer sk-secret-token-999');
        },
      });
    } catch (err) {
      caught = err;
    }
    assert.ok(caught instanceof MissionSinkError);
    assert.match(caught.syncDigest, /^[a-f0-9]{64}$/);
    assert.ok(!caught.message.includes('sk-secret-token-999'));
    assert.ok(caught.message.includes('[REDACTED]'));
  });

  await t.test('6_invariant_and_load_benchmark: preserves 1000-frame conservation, 12/12 fault catching, and p95 < 25ms', async () => {
    const bench = await evaluateMissionPipelineBenchmark(1000);
    assert.equal(bench.framesIn, 1000);
    assert.equal(bench.conservationOk, true);
    assert.equal(bench.baselineFaultsCaught, 0);
    assert.equal(bench.guardedFaultsCaught, 12);
    assert.equal(bench.faultCasesTotal, 12);
    assert.ok(bench.p95Ms < 25, `expected p95Ms < 25, got ${bench.p95Ms}`);
  });
});
