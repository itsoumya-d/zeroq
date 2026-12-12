/** Supported infrastructure and service stack layers for Plan-Build-Run release verification. */
export type StackLayer = 'os' | 'network' | 'database' | 'security' | 'app';

const VALID_LAYERS: ReadonlySet<string> = new Set(['os', 'network', 'database', 'security', 'app']);

export interface ReleaseStepSpec {
  id: string;
  layer: StackLayer;
  name: string;
  maxLatencyMs: number;
}

export interface ProbeOutcome {
  ok: boolean;
  latencyMs?: number;
  detail?: string;
}

export type ReleaseProbeFn = () => ProbeOutcome | Promise<ProbeOutcome>;

export interface ControlledReleaseSpec {
  releaseId: string;
  timeoutMs?: number;
  steps: ReleaseStepSpec[];
}

export interface StepDiagnosticResult {
  id: string;
  layer: StackLayer;
  name: string;
  status: 'passed' | 'failed';
  latencyMs: number;
  reason: string;
}

export interface ControlledReleaseReport {
  releaseId: string;
  passed: boolean;
  rollbackRecommended: boolean;
  stepsIn: number;
  stepsPassed: number;
  stepsFailed: number;
  conservationOk: boolean;
  elapsedMs: number;
  results: StepDiagnosticResult[];
}

/** Raised when a release manifest or step contract is empty or malformed. */
export class ControlledReleaseError extends Error {
  constructor(message: string) {
    super(message);
    this.name = 'ControlledReleaseError';
  }
}

function validateSpec(spec: ControlledReleaseSpec): number {
  if (!spec || typeof spec !== 'object' || Array.isArray(spec)) {
    throw new ControlledReleaseError('Release manifest must be a non-null JSON object');
  }
  if (typeof spec.releaseId !== 'string' || !spec.releaseId.trim()) {
    throw new ControlledReleaseError('releaseId must be a non-empty string');
  }
  const timeoutMs = spec.timeoutMs === undefined ? 5000 : spec.timeoutMs;
  if (typeof timeoutMs !== 'number' || !Number.isFinite(timeoutMs) || timeoutMs <= 0) {
    throw new ControlledReleaseError(`timeoutMs must be a positive number (got ${String(timeoutMs)})`);
  }
  if (!Array.isArray(spec.steps) || spec.steps.length === 0) {
    throw new ControlledReleaseError('steps must be a non-empty array of stack checks');
  }
  for (const step of spec.steps) {
    if (!step || typeof step !== 'object') {
      throw new ControlledReleaseError('Each release step must be an object');
    }
    if (typeof step.id !== 'string' || !step.id.trim()) {
      throw new ControlledReleaseError('Every step must have a non-empty string id');
    }
    if (!VALID_LAYERS.has(step.layer)) {
      throw new ControlledReleaseError(
        `Invalid layer '${String(step.layer)}' on step '${step.id}' (expected os, network, database, security, or app)`,
      );
    }
    if (typeof step.maxLatencyMs !== 'number' || !Number.isFinite(step.maxLatencyMs) || step.maxLatencyMs <= 0) {
      throw new ControlledReleaseError(
        `Step '${step.id}' maxLatencyMs must be > 0 (got ${String(step.maxLatencyMs)})`,
      );
    }
  }
  return timeoutMs;
}

async function runWithTimeout(probe: ReleaseProbeFn, timeoutMs: number): Promise<ProbeOutcome> {
  let timer: ReturnType<typeof setTimeout> | undefined;
  try {
    return await Promise.race([
      Promise.resolve().then(() => probe()),
      new Promise<never>((_, reject) => {
        timer = setTimeout(
          () => reject(new Error(`Probe timed out after ${timeoutMs}ms`)),
          timeoutMs,
        );
      }),
    ]);
  } finally {
    if (timer !== undefined) clearTimeout(timer);
  }
}

/**
 * Execute Plan-Build-Run diagnostics across OS, network, database, security, and app layers.
 * Isolates dependency errors and probe timeouts so all layers report in a single pass.
 */
export async function verifyControlledRelease(
  spec: ControlledReleaseSpec,
  probes: Record<string, ReleaseProbeFn> = {},
): Promise<ControlledReleaseReport> {
  const timeoutMs = validateSpec(spec);
  const startMs = performance.now();
  const results: StepDiagnosticResult[] = [];

  for (const step of spec.steps) {
    const probe = probes[step.id];
    if (!probe) {
      results.push({
        id: step.id,
        layer: step.layer,
        name: step.name,
        status: 'failed',
        latencyMs: 0,
        reason: `Missing diagnostic probe for step '${step.id}'`,
      });
      continue;
    }

    const stepStartMs = performance.now();
    try {
      const outcome = await runWithTimeout(probe, timeoutMs);
      const measuredMs =
        typeof outcome.latencyMs === 'number' && Number.isFinite(outcome.latencyMs) && outcome.latencyMs >= 0
          ? outcome.latencyMs
          : performance.now() - stepStartMs;

      if (!outcome || !outcome.ok) {
        results.push({
          id: step.id,
          layer: step.layer,
          name: step.name,
          status: 'failed',
          latencyMs: Number(measuredMs.toFixed(3)),
          reason: outcome?.detail || `Check '${step.id}' reported unhealthy`,
        });
      } else if (measuredMs > step.maxLatencyMs) {
        results.push({
          id: step.id,
          layer: step.layer,
          name: step.name,
          status: 'failed',
          latencyMs: Number(measuredMs.toFixed(3)),
          reason: `Latency ${measuredMs}ms exceeded maxLatencyMs (${step.maxLatencyMs}ms)`,
        });
      } else {
        results.push({
          id: step.id,
          layer: step.layer,
          name: step.name,
          status: 'passed',
          latencyMs: Number(measuredMs.toFixed(3)),
          reason: outcome.detail || 'ok',
        });
      }
    } catch (err) {
      results.push({
        id: step.id,
        layer: step.layer,
        name: step.name,
        status: 'failed',
        latencyMs: Number((performance.now() - stepStartMs).toFixed(3)),
        reason: err instanceof Error ? err.message : String(err),
      });
    }
  }

  const stepsIn = spec.steps.length;
  const stepsPassed = results.filter((r) => r.status === 'passed').length;
  const stepsFailed = results.length - stepsPassed;
  const elapsedMs = Number((performance.now() - startMs).toFixed(3));

  return {
    releaseId: spec.releaseId.trim(),
    passed: stepsFailed === 0,
    rollbackRecommended: stepsFailed > 0,
    stepsIn,
    stepsPassed,
    stepsFailed,
    conservationOk: stepsPassed + stepsFailed === stepsIn,
    elapsedMs,
    results,
  };
}
