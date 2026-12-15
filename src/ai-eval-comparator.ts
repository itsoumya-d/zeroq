export type AiArchitectureKind = 'rag' | 'finetuned' | 'agentic' | 'hybrid';

export interface EvalCaseMetrics {
  caseId: string;
  architecture: AiArchitectureKind;
  qualityScore: number;
  p95LatencyMs: number;
  costPer1kUsd: number;
  governancePassed: boolean;
  note?: string;
}

export interface ArchitectureSla {
  minQualityScore: number;
  maxP95LatencyMs: number;
  maxCostPer1kUsd: number;
  requireGovernancePass: boolean;
}

export interface ComparatorOptions {
  onReport?: (report: ComparisonReport) => void;
}

export interface ComparisonReport {
  candidateName: string;
  baselineName: string;
  winner: string;
  candidatePassRate: number;
  baselinePassRate: number;
  governanceFailures: { candidate: number; baseline: number };
  qualityDelta: number;
  latencyReductionPct: number;
  costDeltaPct: number;
  sanitizedNotes: string[];
}

export interface ComparatorBenchCase {
  caseId: string;
  expectedWinner: string;
  candidate: EvalCaseMetrics;
  baseline: EvalCaseMetrics;
}

export interface EvalSuiteSummary {
  totalCases: number;
  qualityOnlyMatched: number;
  governedMatched: number;
}

export class EvalComparatorError extends Error {
  constructor(message: string) {
    super(message);
    this.name = 'EvalComparatorError';
  }
}

const SECRET_RE = /(sk-[A-Za-z0-9_-]{6,}|(?:api_key|token|secret)=[^\s,;]+)/gi;

function redact(value: string): string {
  return value.replace(SECRET_RE, '[REDACTED]');
}

function assertNonEmptyName(value: string, label: string): void {
  if (typeof value !== 'string' || value.trim().length === 0) {
    throw new EvalComparatorError(`${label} must be a non-empty string`);
  }
}

function assertSla(sla: ArchitectureSla): void {
  if (!sla || typeof sla !== 'object') throw new EvalComparatorError('SLA configuration is required');
  if (!Number.isFinite(sla.minQualityScore) || sla.minQualityScore < 0 || sla.minQualityScore > 1) {
    throw new EvalComparatorError('minQualityScore must be within [0, 1]');
  }
  if (!Number.isFinite(sla.maxP95LatencyMs) || sla.maxP95LatencyMs <= 0) {
    throw new EvalComparatorError('maxP95LatencyMs must be > 0');
  }
  if (!Number.isFinite(sla.maxCostPer1kUsd) || sla.maxCostPer1kUsd < 0) {
    throw new EvalComparatorError('maxCostPer1kUsd must be >= 0');
  }
}

function assertSuite(cases: EvalCaseMetrics[], label: string): void {
  if (!Array.isArray(cases) || cases.length === 0) {
    throw new EvalComparatorError(`${label} suite must be non-empty`);
  }
  for (const item of cases) {
    assertNonEmptyName(item?.caseId, 'caseId');
    if (!Number.isFinite(item.qualityScore) || item.qualityScore < 0 || item.qualityScore > 1) {
      throw new EvalComparatorError(`Invalid qualityScore for ${item.caseId}`);
    }
    if (!Number.isFinite(item.p95LatencyMs) || item.p95LatencyMs < 0) {
      throw new EvalComparatorError(`Invalid p95LatencyMs for ${item.caseId}`);
    }
    if (!Number.isFinite(item.costPer1kUsd) || item.costPer1kUsd < 0) {
      throw new EvalComparatorError(`Invalid costPer1kUsd for ${item.caseId}`);
    }
  }
}

function meetsSla(item: EvalCaseMetrics, sla: ArchitectureSla): boolean {
  const govOk = sla.requireGovernancePass ? item.governancePassed === true : true;
  return (
    item.qualityScore >= sla.minQualityScore &&
    item.p95LatencyMs <= sla.maxP95LatencyMs &&
    item.costPer1kUsd <= sla.maxCostPer1kUsd &&
    govOk
  );
}

/** Compares candidate and baseline AI architecture eval suites under quality, latency, cost, and governance SLAs. */
export function compareAiArchitectures(
  candidateName: string,
  candidateCases: EvalCaseMetrics[],
  baselineName: string,
  baselineCases: EvalCaseMetrics[],
  sla: ArchitectureSla,
  opts?: ComparatorOptions,
): ComparisonReport {
  assertNonEmptyName(candidateName, 'candidateName');
  assertNonEmptyName(baselineName, 'baselineName');
  assertSla(sla);
  assertSuite(candidateCases, candidateName);
  assertSuite(baselineCases, baselineName);
  if (candidateCases.length !== baselineCases.length) {
    throw new EvalComparatorError(`Case mismatch: ${candidateCases.length} vs ${baselineCases.length}`);
  }
  const byId = new Map<string, EvalCaseMetrics>(baselineCases.map((c) => [c.caseId, c]));
  let candPass = 0;
  let basePass = 0;
  let candGovFail = 0;
  let baseGovFail = 0;
  let candQualSum = 0;
  let baseQualSum = 0;
  let candLatSum = 0;
  let baseLatSum = 0;
  let candCostSum = 0;
  let baseCostSum = 0;
  const sanitizedNotes: string[] = [];

  for (const cand of candidateCases) {
    const base = byId.get(cand.caseId);
    if (!base) throw new EvalComparatorError(`Case mismatch: missing baseline for ${cand.caseId}`);
    if (meetsSla(cand, sla)) candPass++;
    if (meetsSla(base, sla)) basePass++;
    if (!cand.governancePassed) candGovFail++;
    if (!base.governancePassed) baseGovFail++;
    candQualSum += cand.qualityScore;
    baseQualSum += base.qualityScore;
    candLatSum += cand.p95LatencyMs;
    baseLatSum += base.p95LatencyMs;
    candCostSum += cand.costPer1kUsd;
    baseCostSum += base.costPer1kUsd;
    if (cand.note) sanitizedNotes.push(redact(cand.note));
    if (base.note) sanitizedNotes.push(redact(base.note));
  }

  const n = candidateCases.length;
  const candidatePassRate = candPass / n;
  const baselinePassRate = basePass / n;
  const winner = candPass === basePass ? 'tie' : candPass > basePass ? candidateName : baselineName;
  const latencyReductionPct = baseLatSum === 0 ? 0 : ((baseLatSum - candLatSum) / baseLatSum) * 100;
  const costDeltaPct = baseCostSum === 0 ? 0 : ((candCostSum - baseCostSum) / baseCostSum) * 100;

  const report: ComparisonReport = {
    candidateName,
    baselineName,
    winner,
    candidatePassRate,
    baselinePassRate,
    governanceFailures: { candidate: candGovFail, baseline: baseGovFail },
    qualityDelta: (candQualSum - baseQualSum) / n,
    latencyReductionPct,
    costDeltaPct,
    sanitizedNotes,
  };

  if (opts?.onReport) {
    try {
      opts.onReport(report);
    } catch (err) {
      const msg = err instanceof Error ? err.message : String(err);
      throw new EvalComparatorError(`Callback failed: ${msg}`);
    }
  }
  return report;
}

/** Runs a multi-case architectural benchmark contrasting naive quality-only vs governed SLA comparisons. */
export function runComparatorEvalSuite(
  benchCases: ComparatorBenchCase[],
  candidateName: string,
  baselineName: string,
  sla: ArchitectureSla,
): EvalSuiteSummary {
  if (!Array.isArray(benchCases) || benchCases.length === 0) {
    throw new EvalComparatorError('benchCases must be non-empty');
  }
  let qualityOnlyMatched = 0;
  let governedMatched = 0;
  for (const item of benchCases) {
    const rep = compareAiArchitectures(candidateName, [item.candidate], baselineName, [item.baseline], sla);
    if (rep.winner === item.expectedWinner) governedMatched++;
    const cPass = item.candidate.qualityScore >= sla.minQualityScore;
    const bPass = item.baseline.qualityScore >= sla.minQualityScore;
    const naiveWinner = cPass === bPass ? 'tie' : cPass ? candidateName : baselineName;
    if (naiveWinner === item.expectedWinner) qualityOnlyMatched++;
  }
  return { totalCases: benchCases.length, qualityOnlyMatched, governedMatched };
}
