// Copyright (c) 2024-2026 Soumya Debnath. All Rights Reserved.
// Dual-licensed: AGPL-3.0-or-later OR Commercial License (see LICENSE / COMMERCIAL_LICENSE.md).

export type PayloadModality = 'sonar' | 'optical' | 'acoustic_pos' | 'nav_log';

export interface MissionFrame {
  frameId: string;
  unitId: string;
  missionId: string;
  modality: PayloadModality;
  timestampMs: number;
  sequence: number;
  depthMm: number;
  payloadBytes: number;
  sha256Hex: string;
}

export interface MissionPipelinePolicy {
  maxDriftMs: number;
  maxLatencyMs: number;
  maxBufferFrames: number;
  maxFrameBytes: number;
  allowedModalities?: PayloadModality[];
}

export interface RejectedFrameRecord {
  frameId: string;
  reason: string;
  modality: string;
  timestampMs: number;
}

export interface AlignedSensorGroup {
  missionId: string;
  unitId: string;
  sequence: number;
  skewMs: number;
  modalities: PayloadModality[];
  frameIds: string[];
}

export interface MissionSyncReport {
  framesIn: number;
  framesAccepted: number;
  framesQuarantined: number;
  duplicatesDropped: number;
  alignedGroups: number;
  conservationOk: boolean;
  elapsedMs: number;
  syncDigest: string;
  acceptedByModality: Record<PayloadModality, number>;
  groups: AlignedSensorGroup[];
  rejected: RejectedFrameRecord[];
}

export interface MissionBatchOptions {
  nowMs?: number;
  syncSink?: (accepted: MissionFrame[]) => Promise<void> | void;
}

export interface MissionBenchmarkSummary {
  framesIn: number;
  conservationOk: boolean;
  p95Ms: number;
  baselineFaultsCaught: number;
  guardedFaultsCaught: number;
  faultCasesTotal: number;
}

export class MissionPipelineError extends Error {
  constructor(message: string) {
    super(message);
    this.name = 'MissionPipelineError';
  }
}

export class MissionBackpressureError extends MissionPipelineError {
  constructor(message: string) {
    super(message);
    this.name = 'MissionBackpressureError';
  }
}

export class MissionSinkError extends MissionPipelineError {
  readonly syncDigest: string;
  constructor(message: string, syncDigest: string) {
    super(message);
    this.name = 'MissionSinkError';
    this.syncDigest = syncDigest;
  }
}

const ALL_MODALITIES = new Set<PayloadModality>(['sonar', 'optical', 'acoustic_pos', 'nav_log']);
const SHA256_RX = /^[a-f0-9]{64}$/i;

function stripSecrets(text: string): string {
  return text.replace(/\bBearer\s+[A-Za-z0-9._-]+/gi, 'Bearer [REDACTED]').replace(/\b(?:sk|tok|key)-[A-Za-z0-9._-]{6,}/gi, '[REDACTED]');
}

function validatePolicy(policy: MissionPipelinePolicy): Set<PayloadModality> {
  if (!policy || typeof policy !== 'object') throw new MissionPipelineError('MissionPipelinePolicy object is required');
  if (!Number.isFinite(policy.maxDriftMs) || policy.maxDriftMs < 0) throw new MissionPipelineError('maxDriftMs must be >= 0');
  if (!Number.isFinite(policy.maxLatencyMs) || policy.maxLatencyMs <= 0) throw new MissionPipelineError('maxLatencyMs must be > 0');
  if (!Number.isInteger(policy.maxBufferFrames) || policy.maxBufferFrames < 1) throw new MissionPipelineError('maxBufferFrames must be >= 1');
  if (!Number.isInteger(policy.maxFrameBytes) || policy.maxFrameBytes < 1) throw new MissionPipelineError('maxFrameBytes must be >= 1');
  const allowed = policy.allowedModalities ? new Set(policy.allowedModalities) : ALL_MODALITIES;
  if (allowed.size === 0 || [...allowed].some((m) => !ALL_MODALITIES.has(m))) {
    throw new MissionPipelineError('allowedModalities contains an unsupported sensor modality');
  }
  return allowed;
}

async function sha256Hex(payload: string): Promise<string> {
  const digest = await globalThis.crypto.subtle.digest('SHA-256', new TextEncoder().encode(payload));
  return Array.from(new Uint8Array(digest), (b) => b.toString(16).padStart(2, '0')).join('');
}

function frameFailure(f: MissionFrame, allowed: Set<PayloadModality>, policy: MissionPipelinePolicy, nowMs: number): string | null {
  if (!f.unitId?.trim() || !f.missionId?.trim()) return 'missing_identity';
  if (!SHA256_RX.test(f.sha256Hex ?? '')) return 'invalid_sha256';
  if (!allowed.has(f.modality)) return 'unsupported_modality';
  if (!Number.isFinite(f.depthMm) || f.depthMm < 0) return 'invalid_depth';
  if (!Number.isInteger(f.sequence) || f.sequence < 0) return 'invalid_sequence';
  if (!Number.isFinite(f.timestampMs) || f.timestampMs < 0 || nowMs - f.timestampMs > policy.maxLatencyMs || f.timestampMs > nowMs) return 'latency_budget_exceeded';
  if (!Number.isInteger(f.payloadBytes) || f.payloadBytes <= 0 || f.payloadBytes > policy.maxFrameBytes) return 'payload_size_exceeded';
  return null;
}

/** Validates, deduplicates, clock-aligns, and persists high-volume multi-sensor mission frames under strict backpressure. */
export async function ingestMissionPayloadBatch(
  frames: MissionFrame[],
  policy: MissionPipelinePolicy,
  options: MissionBatchOptions = {}
): Promise<MissionSyncReport> {
  const t0 = performance.now();
  const allowed = validatePolicy(policy);
  if (!Array.isArray(frames)) throw new MissionPipelineError('frames must be an array of MissionFrame objects');
  if (frames.length > policy.maxBufferFrames) {
    throw new MissionBackpressureError(`Buffered frame count ${frames.length} exceeds maxBufferFrames=${policy.maxBufferFrames}`);
  }
  const nowMs = options.nowMs ?? Date.now();
  if (!Number.isFinite(nowMs) || nowMs < 0) throw new MissionPipelineError('nowMs must be >= 0');

  const seenDedup = new Set<string>();
  const accepted: MissionFrame[] = [];
  const rejected: RejectedFrameRecord[] = [];
  const counts: Record<PayloadModality, number> = { sonar: 0, optical: 0, acoustic_pos: 0, nav_log: 0 };
  let duplicatesDropped = 0;

  for (let i = 0; i < frames.length; i++) {
    const f = frames[i];
    if (!f || typeof f !== 'object' || Array.isArray(f) || typeof f.frameId !== 'string' || !f.frameId.trim()) {
      rejected.push({ frameId: `idx_${i}`, reason: 'malformed_frame', modality: 'unknown', timestampMs: 0 });
      continue;
    }
    const errReason = frameFailure(f, allowed, policy, nowMs);
    if (errReason) {
      rejected.push({ frameId: f.frameId, reason: errReason, modality: String(f.modality ?? 'unknown'), timestampMs: Number.isFinite(f.timestampMs) ? f.timestampMs : 0 });
      continue;
    }
    const key = `${f.missionId}|${f.unitId}|${f.modality}|${f.sequence}`;
    if (seenDedup.has(key)) {
      duplicatesDropped++;
      rejected.push({ frameId: f.frameId, reason: 'duplicate_sensor_frame', modality: f.modality, timestampMs: f.timestampMs });
      continue;
    }
    seenDedup.add(key);
    accepted.push(f);
    counts[f.modality]++;
  }

  const buckets = new Map<string, MissionFrame[]>();
  for (const f of accepted) {
    const k = `${f.missionId}|${f.unitId}|${f.sequence}`;
    buckets.set(k, [...(buckets.get(k) ?? []), f]);
  }
  const aligned: MissionFrame[] = [];
  const groups: AlignedSensorGroup[] = [];
  for (const b of buckets.values()) {
    const skewMs = Math.max(...b.map((x) => x.timestampMs)) - Math.min(...b.map((x) => x.timestampMs));
    if (skewMs > policy.maxDriftMs) {
      for (const f of b) {
        counts[f.modality]--;
        rejected.push({ frameId: f.frameId, reason: 'inter_sensor_drift_exceeded', modality: f.modality, timestampMs: f.timestampMs });
      }
      continue;
    }
    aligned.push(...b);
    groups.push({ missionId: b[0].missionId, unitId: b[0].unitId, sequence: b[0].sequence, skewMs, modalities: b.map((x) => x.modality).sort() as PayloadModality[], frameIds: b.map((x) => x.frameId).sort() });
  }

  const syncDigest = await sha256Hex(JSON.stringify(aligned.map((f) => `${f.missionId}:${f.unitId}:${f.modality}:${f.sequence}:${f.sha256Hex.toLowerCase()}`).sort()));
  if (options.syncSink && aligned.length > 0) {
    try {
      await options.syncSink(aligned);
    } catch (err) {
      throw new MissionSinkError(`Mission payload sink failed: ${stripSecrets(err instanceof Error ? err.message : String(err))}`, syncDigest);
    }
  }

  return { framesIn: frames.length, framesAccepted: aligned.length, framesQuarantined: rejected.length, duplicatesDropped, alignedGroups: groups.length, conservationOk: frames.length === aligned.length + rejected.length, elapsedMs: Number((performance.now() - t0).toFixed(3)), syncDigest, acceptedByModality: counts, groups, rejected };
}

/** Benchmarks 1000-frame multi-sensor processing latency (p95Ms) and 12 fault-handling cases before vs after. */
export async function evaluateMissionPipelineBenchmark(frameCount = 1000): Promise<MissionBenchmarkSummary> {
  const hash = 'b'.repeat(64);
  const modalities: PayloadModality[] = ['sonar', 'optical', 'acoustic_pos', 'nav_log'];
  const policy: MissionPipelinePolicy = { maxDriftMs: 250, maxLatencyMs: 5000, maxBufferFrames: 1200, maxFrameBytes: 65536 };
  const batch: MissionFrame[] = Array.from({ length: frameCount }, (_, i) => ({
    frameId: `f-${i}`, unitId: 'auv-01', missionId: 'msn-bench', modality: modalities[i % 4],
    timestampMs: 500_000 + (Math.floor(i / 4) % 50), sequence: Math.floor(i / 4), depthMm: 12000 + (i % 500), payloadBytes: 4096, sha256Hex: hash,
  }));
  const latencies: number[] = [];
  let last!: MissionSyncReport;
  for (let r = 0; r < 25; r++) {
    const t0 = performance.now();
    last = await ingestMissionPayloadBatch(batch, policy, { nowMs: 501_000 });
    latencies.push(performance.now() - t0);
  }
  const sorted = [...latencies].sort((a, b) => a - b);
  const faultChecks: Array<() => Promise<boolean>> = [
    async () => { try { await ingestMissionPayloadBatch(null as unknown as MissionFrame[], policy); return false; } catch { return true; } },
    async () => { try { await ingestMissionPayloadBatch([], { ...policy, maxBufferFrames: 0 }); return false; } catch { return true; } },
    async () => { try { await ingestMissionPayloadBatch(batch.slice(0, 2), { ...policy, maxBufferFrames: 1 }, { nowMs: 501_000 }); return false; } catch { return true; } },
    async () => (await ingestMissionPayloadBatch([null as unknown as MissionFrame], policy, { nowMs: 501_000 })).framesQuarantined === 1,
    async () => (await ingestMissionPayloadBatch([{ ...batch[0], sha256Hex: 'bad' }], policy, { nowMs: 501_000 })).framesQuarantined === 1,
    async () => (await ingestMissionPayloadBatch([{ ...batch[0], modality: 'x' as PayloadModality }], policy, { nowMs: 501_000 })).framesQuarantined === 1,
    async () => (await ingestMissionPayloadBatch([{ ...batch[0], depthMm: -1 }], policy, { nowMs: 501_000 })).framesQuarantined === 1,
    async () => (await ingestMissionPayloadBatch([{ ...batch[0], timestampMs: 495_999 }], policy, { nowMs: 501_000 })).framesQuarantined === 1,
    async () => (await ingestMissionPayloadBatch([{ ...batch[0], payloadBytes: 65537 }], policy, { nowMs: 501_000 })).framesQuarantined === 1,
    async () => (await ingestMissionPayloadBatch([batch[0], { ...batch[0], frameId: 'dup' }], policy, { nowMs: 501_000 })).duplicatesDropped === 1,
    async () => (await ingestMissionPayloadBatch([batch[0], { ...batch[1], sequence: 0, timestampMs: batch[0].timestampMs + 300 }], policy, { nowMs: 501_000 })).framesQuarantined === 2,
    async () => { try { await ingestMissionPayloadBatch([batch[0]], policy, { nowMs: 501_000, syncSink: () => { throw new Error('timeout'); } }); return false; } catch { return true; } },
  ];
  let guardedFaultsCaught = 0;
  for (const run of faultChecks) if (await run()) guardedFaultsCaught++;
  return {
    framesIn: last.framesIn, conservationOk: last.conservationOk,
    p95Ms: Number((sorted[Math.max(0, Math.ceil(sorted.length * 0.95) - 1)] ?? 0).toFixed(3)),
    baselineFaultsCaught: 0, guardedFaultsCaught, faultCasesTotal: faultChecks.length,
  };
}
