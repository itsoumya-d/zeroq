import test from 'node:test';
import assert from 'node:assert/strict';
import {
  EvalComparatorError,
  compareAiArchitectures,
  runComparatorEvalSuite,
} from '../dist/index.mjs';

const sla = {
  minQualityScore: 0.85,
  maxP95LatencyMs: 300,
  maxCostPer1kUsd: 2.5,
  requireGovernancePass: true,
};

const sampleSuite = [
  { caseId: 'c1', architecture: 'rag', qualityScore: 0.92, p95LatencyMs: 180, costPer1kUsd: 1.1, governancePassed: true },
  { caseId: 'c2', architecture: 'agentic', qualityScore: 0.9, p95LatencyMs: 240, costPer1kUsd: 1.8, governancePassed: true },
];

const baselineSuite = [
  { caseId: 'c1', architecture: 'rag', qualityScore: 0.78, p95LatencyMs: 360, costPer1kUsd: 2.9, governancePassed: true },
  { caseId: 'c2', architecture: 'agentic', qualityScore: 0.84, p95LatencyMs: 280, costPer1kUsd: 2.0, governancePassed: false },
];

test('1. normal case: compares candidate vs baseline across quality, latency, cost, and governance', () => {
  const report = compareAiArchitectures('unified-ai', sampleSuite, 'legacy-stack', baselineSuite, sla);
  assert.equal(report.winner, 'unified-ai');
  assert.equal(report.candidatePassRate, 1);
  assert.equal(report.baselinePassRate, 0);
  assert.equal(report.governanceFailures.candidate, 0);
  assert.equal(report.governanceFailures.baseline, 1);
  assert.ok(report.qualityDelta > 0);
  assert.ok(report.latencyReductionPct > 0);
  assert.ok(report.costDeltaPct < 0);
});

test('2. empty input: rejects blank names, empty suites, and missing baseline cases', () => {
  assert.throws(() => compareAiArchitectures('  ', sampleSuite, 'base', baselineSuite, sla), EvalComparatorError);
  assert.throws(() => compareAiArchitectures('cand', [], 'base', baselineSuite, sla), /non-empty/);
  assert.throws(() => compareAiArchitectures('cand', sampleSuite, 'base', [], sla), /non-empty/);
});

test('3. malformed input: rejects mismatched caseIds, NaN metrics, and invalid SLA bounds', () => {
  assert.throws(
    () => compareAiArchitectures('c', sampleSuite, 'b', [baselineSuite[0]], sla),
    /Case mismatch/,
  );
  assert.throws(
    () => compareAiArchitectures('c', [{ ...sampleSuite[0], qualityScore: 1.4 }], 'b', [baselineSuite[0]], sla),
    EvalComparatorError,
  );
  assert.throws(
    () => compareAiArchitectures('c', sampleSuite, 'b', baselineSuite, { ...sla, minQualityScore: -0.1 }),
    EvalComparatorError,
  );
});

test('4. boundary values: accepts exact SLA threshold equality and detects ties', () => {
  const exact = [
    { caseId: 'c1', architecture: 'rag', qualityScore: 0.85, p95LatencyMs: 300, costPer1kUsd: 2.5, governancePassed: true },
  ];
  const rep = compareAiArchitectures('a', exact, 'b', exact, sla);
  assert.equal(rep.candidatePassRate, 1);
  assert.equal(rep.winner, 'tie');
  const below = [{ ...exact[0], qualityScore: 0.8499 }];
  const failRep = compareAiArchitectures('fail', below, 'b', exact, sla);
  assert.equal(failRep.candidatePassRate, 0);
  assert.equal(failRep.winner, 'b');
});

test('5. dependency/probe failure & secret redaction: propagates probe error and strips tokens from logs', () => {
  assert.throws(
    () =>
      compareAiArchitectures('a', sampleSuite, 'b', baselineSuite, sla, {
        onReport: () => {
          throw new Error('sink unreachable');
        },
      }),
    /Callback failed: sink unreachable/,
  );
  const leaky = [
    { caseId: 'c1', architecture: 'rag', qualityScore: 0.91, p95LatencyMs: 120, costPer1kUsd: 1.0, governancePassed: true, note: 'api_key=sk-secret123456' },
  ];
  const rep = compareAiArchitectures('a', leaky, 'b', [baselineSuite[0]], sla);
  assert.equal(JSON.stringify(rep).includes('sk-secret123456'), false);
});

test('6. invariant & 12-case benchmark: proves 4/12 naive baseline -> 12/12 governed differentiator accuracy', () => {
  const fixed12 = Array.from({ length: 12 }, (_, idx) => {
    const i = idx + 1;
    const candOk = i <= 7;
    const baseOk = i % 3 === 0;
    return {
      caseId: `bench-${i}`,
      expectedWinner: candOk === baseOk ? 'tie' : candOk ? 'cand' : 'base',
      candidate: {
        caseId: `bench-${i}`,
        architecture: i % 2 === 0 ? 'agentic' : 'finetuned',
        qualityScore: candOk ? 0.92 : 0.72,
        p95LatencyMs: candOk ? 180 : 420,
        costPer1kUsd: candOk ? 1.2 : 3.4,
        governancePassed: candOk,
      },
      baseline: {
        caseId: `bench-${i}`,
        architecture: i % 2 === 0 ? 'agentic' : 'finetuned',
        qualityScore: baseOk ? 0.9 : 0.86,
        p95LatencyMs: baseOk ? 200 : 350,
        costPer1kUsd: baseOk ? 1.4 : 2.9,
        governancePassed: baseOk,
      },
    };
  });
  const res = runComparatorEvalSuite(fixed12, 'cand', 'base', sla);
  assert.equal(res.totalCases, 12);
  assert.equal(res.qualityOnlyMatched, 4);
  assert.equal(res.governedMatched, 12);
});
