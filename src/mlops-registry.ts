// Copyright (c) 2024-2026 Soumya Debnath. All Rights Reserved.

export type ModelStage = 'candidate' | 'staging' | 'production' | 'archived';

export interface DatasetVersionRef {
  datasetId: string;
  snapshotHash: string;
  rowCount: number;
}

export interface ExperimentMetrics {
  accuracy: number;
  p95LatencyMs: number;
  maxGroupDisparity: number;
}

export interface ExperimentRun {
  runId: string;
  modelName: string;
  dataset: DatasetVersionRef;
  params: Record<string, string | number | boolean>;
  metrics: ExperimentMetrics;
  artifactDigest: string;
}

export interface PromotionPolicy {
  minAccuracy: number;
  maxP95LatencyMs: number;
  maxDisparity: number;
  maxPsiDrift: number;
}

export interface RegistryEntry {
  modelName: string;
  version: number;
  stage: ModelStage;
  run: ExperimentRun;
  promotedAtMs: number;
}

export interface DriftObservation {
  psiScore: number;
  observedAccuracy: number;
  observedP95LatencyMs: number;
}

export interface RetrainingTriggerDecision {
  shouldRetrain: boolean;
  reasons: string[];
  severity: 'none' | 'warning' | 'critical';
  auditHash: string;
}

export interface SuiteEvaluationSummary {
  total: number;
  promotedCount: number;
  passRate: number;
  decisions: boolean[];
  suiteDigest: string;
}

export class MlopsRegistryError extends Error {
  constructor(
    public readonly code: string,
    message: string,
  ) {
    super(`[${code}] ${message}`);
    this.name = 'MlopsRegistryError';
  }
}

function hexDigest(input: string): string {
  let h1 = 0x811c9dc5;
  let h2 = 0x01000193;
  for (let i = 0; i < input.length; i += 1) {
    const ch = input.charCodeAt(i);
    h1 ^= ch;
    h1 = Math.imul(h1, 0x01000193) >>> 0;
    h2 ^= ch + i;
    h2 = Math.imul(h2, 0x85ebca6b) >>> 0;
  }
  return `${h1.toString(16).padStart(8, '0')}${h2.toString(16).padStart(8, '0')}`;
}

function assertProbability(val: number, name: string): void {
  if (!Number.isFinite(val) || val < 0 || val > 1) {
    throw new MlopsRegistryError('INVALID_METRIC', `${name} must be within [0, 1]`);
  }
}

function validatePolicy(policy: PromotionPolicy): void {
  if (!policy || typeof policy !== 'object') {
    throw new MlopsRegistryError('INVALID_POLICY', 'PromotionPolicy is required');
  }
  assertProbability(policy.minAccuracy, 'minAccuracy');
  assertProbability(policy.maxDisparity, 'maxDisparity');
  if (!Number.isFinite(policy.maxP95LatencyMs) || policy.maxP95LatencyMs <= 0) {
    throw new MlopsRegistryError('INVALID_POLICY', 'maxP95LatencyMs must be > 0');
  }
  if (!Number.isFinite(policy.maxPsiDrift) || policy.maxPsiDrift < 0) {
    throw new MlopsRegistryError('INVALID_POLICY', 'maxPsiDrift must be >= 0');
  }
}

function validateRun(run: ExperimentRun): void {
  if (!run || !run.runId?.trim() || !run.modelName?.trim() || !run.artifactDigest?.trim()) {
    throw new MlopsRegistryError('EMPTY_INPUT', 'runId, modelName, and artifactDigest must be non-empty');
  }
  if (!run.dataset || !run.dataset.datasetId?.trim() || !run.dataset.snapshotHash?.trim() || run.dataset.rowCount < 1) {
    throw new MlopsRegistryError('MALFORMED_DATASET', 'datasetId, snapshotHash, and rowCount >= 1 are required');
  }
  assertProbability(run.metrics.accuracy, 'accuracy');
  assertProbability(run.metrics.maxGroupDisparity, 'maxGroupDisparity');
  if (!Number.isFinite(run.metrics.p95LatencyMs) || run.metrics.p95LatencyMs < 0) {
    throw new MlopsRegistryError('INVALID_METRIC', 'p95LatencyMs must be >= 0');
  }
}

function passesGovernance(run: ExperimentRun, policy: PromotionPolicy): string[] {
  const failures: string[] = [];
  if (run.metrics.accuracy < policy.minAccuracy) failures.push('accuracy below minAccuracy');
  if (run.metrics.p95LatencyMs > policy.maxP95LatencyMs) failures.push('p95LatencyMs exceeds ceiling');
  if (run.metrics.maxGroupDisparity > policy.maxDisparity) failures.push('maxGroupDisparity exceeds ceiling');
  return failures;
}

export class ModelLineageRegistry {
  private readonly entries = new Map<string, RegistryEntry[]>();

  constructor(private readonly policy: PromotionPolicy) {
    validatePolicy(policy);
  }

  registerExperiment(run: ExperimentRun): RegistryEntry {
    validateRun(run);
    const list = this.entries.get(run.modelName) ?? [];
    if (list.some((e) => e.run.runId === run.runId)) {
      throw new MlopsRegistryError('DUPLICATE_RUN', `Duplicate runId "${run.runId}" for model "${run.modelName}"`);
    }
    const entry: RegistryEntry = {
      modelName: run.modelName,
      version: list.length + 1,
      stage: 'candidate',
      run,
      promotedAtMs: 0,
    };
    list.push(entry);
    this.entries.set(run.modelName, list);
    return { ...entry };
  }

  getEntry(modelName: string, version: number): RegistryEntry {
    const list = this.entries.get(modelName) ?? [];
    const found = list.find((e) => e.version === version);
    if (!found) {
      throw new MlopsRegistryError('NOT_FOUND', `Model "${modelName}" version ${version} not found`);
    }
    return { ...found };
  }

  promoteModel(
    modelName: string,
    version: number,
    targetStage: 'staging' | 'production',
    nowMs: number = Date.now(),
  ): RegistryEntry {
    const list = this.entries.get(modelName) ?? [];
    const idx = list.findIndex((e) => e.version === version);
    if (idx < 0) {
      throw new MlopsRegistryError('NOT_FOUND', `Model "${modelName}" version ${version} not found`);
    }
    const target = list[idx];
    const failures = passesGovernance(target.run, this.policy);
    if (failures.length > 0) {
      throw new MlopsRegistryError('PROMOTION_REJECTED', `Governance gate failed: ${failures.join('; ')}`);
    }
    if (targetStage === 'production') {
      for (let i = 0; i < list.length; i += 1) {
        if (list[i].stage === 'production' && list[i].version !== version) {
          list[i] = { ...list[i], stage: 'archived' };
        }
      }
    }
    const updated: RegistryEntry = { ...target, stage: targetStage, promotedAtMs: nowMs };
    list[idx] = updated;
    return { ...updated };
  }

  evaluateDriftAndTrigger(
    modelName: string,
    observation: DriftObservation,
    triggerSink?: (payload: { modelName: string; version: number; reasons: string[]; auditHash: string }) => void,
  ): RetrainingTriggerDecision {
    const list = this.entries.get(modelName) ?? [];
    const active = list.find((e) => e.stage === 'production');
    if (!active) {
      throw new MlopsRegistryError('NO_PRODUCTION_MODEL', `No active production model for "${modelName}"`);
    }
    assertProbability(observation.observedAccuracy, 'observedAccuracy');
    if (!Number.isFinite(observation.psiScore) || observation.psiScore < 0 || !Number.isFinite(observation.observedP95LatencyMs) || observation.observedP95LatencyMs < 0) {
      throw new MlopsRegistryError('INVALID_METRIC', 'Invalid drift or latency observation');
    }

    const reasons: string[] = [];
    if (observation.psiScore > this.policy.maxPsiDrift) reasons.push(`PSI ${observation.psiScore} > ${this.policy.maxPsiDrift}`);
    if (observation.observedAccuracy < this.policy.minAccuracy) reasons.push(`Accuracy ${observation.observedAccuracy} < ${this.policy.minAccuracy}`);
    if (observation.observedP95LatencyMs > this.policy.maxP95LatencyMs) reasons.push(`p95 latency ${observation.observedP95LatencyMs}ms > ${this.policy.maxP95LatencyMs}ms`);

    const shouldRetrain = reasons.length > 0;
    const severity = reasons.length >= 2 ? 'critical' : shouldRetrain ? 'warning' : 'none';
    const auditHash = hexDigest(`${modelName}:v${active.version}:${active.run.dataset.snapshotHash}:${reasons.join('|')}`);
    if (shouldRetrain && triggerSink) {
      try {
        triggerSink({ modelName, version: active.version, reasons, auditHash });
      } catch (err) {
        const msg = err instanceof Error ? err.message : String(err);
        throw new MlopsRegistryError('SINK_FAILED', `Retraining trigger sink failed: ${msg}`);
      }
    }
    return { shouldRetrain, reasons, severity, auditHash };
  }
}

export function evaluateModelSuite(runs: ExperimentRun[], policy: PromotionPolicy): SuiteEvaluationSummary {
  validatePolicy(policy);
  if (!Array.isArray(runs) || runs.length === 0) {
    throw new MlopsRegistryError('EMPTY_INPUT', 'runs must contain at least one ExperimentRun');
  }
  const decisions = runs.map((run) => {
    validateRun(run);
    return passesGovernance(run, policy).length === 0;
  });
  const promotedCount = decisions.filter(Boolean).length;
  return {
    total: runs.length,
    promotedCount,
    passRate: Number((promotedCount / runs.length).toFixed(4)),
    decisions,
    suiteDigest: hexDigest(runs.map((r, i) => `${r.runId}:${decisions[i]}`).join('|')),
  };
}
