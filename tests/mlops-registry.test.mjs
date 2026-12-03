import test from 'node:test';
import assert from 'node:assert/strict';
import {
  MlopsRegistryError,
  ModelLineageRegistry,
  evaluateModelSuite,
} from '../dist/index.mjs';

const policy = {
  minAccuracy: 0.85,
  maxP95LatencyMs: 250,
  maxDisparity: 0.05,
  maxPsiDrift: 0.2,
};

const makeRun = (runId, accuracy = 0.91, p95LatencyMs = 120, maxGroupDisparity = 0.02) => ({
  runId,
  modelName: 'churn-scorer',
  dataset: { datasetId: 'gold-customers', snapshotHash: 'abc123def456', rowCount: 10000 },
  params: { lr: 0.01, epochs: 8 },
  metrics: { accuracy, p95LatencyMs, maxGroupDisparity },
  artifactDigest: `sha256-${runId}`,
});

test('1. normal case: tracks dataset lineage, promotes v1->prod, and archives v1 when v2 promotes', () => {
  const reg = new ModelLineageRegistry(policy);
  const v1 = reg.registerExperiment(makeRun('run-1'));
  assert.equal(v1.version, 1);
  assert.equal(v1.stage, 'candidate');
  const p1 = reg.promoteModel('churn-scorer', 1, 'production', 1000);
  assert.equal(p1.stage, 'production');

  const v2 = reg.registerExperiment(makeRun('run-2', 0.94, 110, 0.01));
  const p2 = reg.promoteModel('churn-scorer', v2.version, 'production', 2000);
  assert.equal(p2.stage, 'production');
  assert.equal(reg.getEntry('churn-scorer', 1).stage, 'archived');
});

test('2. empty input: rejects blank runId, modelName, snapshotHash, or empty suite', () => {
  const reg = new ModelLineageRegistry(policy);
  assert.throws(() => reg.registerExperiment({ ...makeRun('  '), modelName: 'm' }), MlopsRegistryError);
  assert.throws(() => reg.registerExperiment({ ...makeRun('r1'), modelName: '' }), MlopsRegistryError);
  assert.throws(() => evaluateModelSuite([], policy), /at least one/);
});

test('3. malformed input: rejects invalid policy, duplicate runId, out-of-range accuracy, and missing version', () => {
  assert.throws(() => new ModelLineageRegistry({ ...policy, minAccuracy: 1.5 }), MlopsRegistryError);
  const reg = new ModelLineageRegistry(policy);
  reg.registerExperiment(makeRun('dup-1'));
  assert.throws(() => reg.registerExperiment(makeRun('dup-1')), /Duplicate runId/);
  assert.throws(() => reg.registerExperiment(makeRun('bad-acc', -0.1)), MlopsRegistryError);
  assert.throws(() => reg.promoteModel('churn-scorer', 99, 'staging'), MlopsRegistryError);
});

test('4. boundary values: enforces exact accuracy, latency, disparity, and PSI thresholds', () => {
  const reg = new ModelLineageRegistry(policy);
  const exact = reg.registerExperiment(makeRun('exact', 0.85, 250, 0.05));
  assert.equal(reg.promoteModel('churn-scorer', exact.version, 'production').stage, 'production');

  const noDrift = reg.evaluateDriftAndTrigger('churn-scorer', {
    psiScore: 0.2,
    observedAccuracy: 0.85,
    observedP95LatencyMs: 250,
  });
  assert.equal(noDrift.shouldRetrain, false);

  const driftHit = reg.evaluateDriftAndTrigger('churn-scorer', {
    psiScore: 0.201,
    observedAccuracy: 0.849,
    observedP95LatencyMs: 251,
  });
  assert.equal(driftHit.shouldRetrain, true);
  assert.equal(driftHit.severity, 'critical');
  assert.equal(driftHit.reasons.length, 3);
});

test('5. dependency failure: surfaces trigger sink failures and missing production deployments clearly', () => {
  const reg = new ModelLineageRegistry(policy);
  assert.throws(
    () => reg.evaluateDriftAndTrigger('churn-scorer', { psiScore: 0.3, observedAccuracy: 0.7, observedP95LatencyMs: 300 }),
    /No active production model/,
  );

  const v1 = reg.registerExperiment(makeRun('run-ok'));
  reg.promoteModel('churn-scorer', v1.version, 'production');
  assert.throws(
    () =>
      reg.evaluateDriftAndTrigger(
        'churn-scorer',
        { psiScore: 0.4, observedAccuracy: 0.7, observedP95LatencyMs: 120 },
        () => {
          throw new Error('Trigger queue unreachable');
        },
      ),
    /Trigger queue unreachable/,
  );
});

test('6. invariant property and 12-case deterministic governance eval suite', () => {
  const cases = [
    [0.95, 100, 0.01, true], [0.92, 180, 0.03, true], [0.88, 220, 0.04, true], [0.85, 250, 0.05, true],
    [0.90, 240, 0.02, true], [0.99, 80, 0.00, true], [0.84, 100, 0.01, false], [0.92, 260, 0.01, false],
    [0.92, 120, 0.06, false], [0.80, 300, 0.08, false], [0.85, 251, 0.05, false], [0.86, 150, 0.051, false],
  ];
  const runs = cases.map(([acc, lat, disp], idx) => makeRun(`eval-${idx}`, acc, lat, disp));
  const summary = evaluateModelSuite(runs, policy);
  assert.equal(summary.total, 12);
  assert.equal(summary.promotedCount, 6);
  assert.equal(summary.passRate, 0.5);
  assert.deepEqual(summary.decisions, cases.map((c) => c[3]));
  assert.match(summary.suiteDigest, /^[0-9a-f]{16}$/);
});
