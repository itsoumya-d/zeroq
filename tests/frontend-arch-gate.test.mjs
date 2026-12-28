import assert from 'node:assert/strict';
import test from 'node:test';
import { FrontendArchGateError, auditFrontendArchitecture, auditFrontendFromLoader } from '../dist/index.mjs';

const POLICY = {
  layerOrder: ['shared', 'ui', 'features', 'pages'],
  requireStrictTs: true,
  requireCiPipeline: true,
  requireE2eTests: true,
  maxAnyCount: 0,
  minUnitTestRatio: 0.5,
  maxFrameBudgetMs: 16,
  maxA11yViolations: 0,
};

const snap = (overrides = {}) => ({
  strictTs: true, ciConfigured: true, e2eTestCount: 2, maxObservedFrameMs: 12.4, a11yViolations: 0,
  modules: [
    { path: 'shared/types.ts', layer: 'shared', imports: [], hasUnitTest: true, anyCount: 0 },
    { path: 'ui/Button.tsx', layer: 'ui', imports: ['shared/types.ts'], hasUnitTest: true, anyCount: 0 },
    { path: 'features/alerts/List.tsx', layer: 'features', imports: ['ui/Button.tsx', 'shared/types.ts'], hasUnitTest: true, anyCount: 0 },
    { path: 'pages/Dashboard.tsx', layer: 'pages', imports: ['features/alerts/List.tsx'], hasUnitTest: false, anyCount: 0 },
  ],
  ...overrides,
});

const naiveTsOnly = (s) => !s.strictTs || s.modules.some((m) => m.anyCount > 0);

test('passes a clean layered frontend snapshot within frame and a11y budgets', () => {
  const r = auditFrontendArchitecture(snap(), POLICY);
  assert.deepEqual({ p: r.passed, v: r.violations.length, n: r.modulesChecked, c: r.cleanModules, ok: r.conservationOk, u: r.unitTestRatio },
    { p: true, v: 0, n: 4, c: 4, ok: true, u: 0.75 });
});

test('rejects empty modules array with invalid_input error', () => {
  assert.throws(() => auditFrontendArchitecture(snap({ modules: [] }), POLICY),
    (e) => e instanceof FrontendArchGateError && e.stage === 'invalid_input');
});

test('rejects malformed snapshots, duplicate paths, and unknown layers', () => {
  assert.throws(() => auditFrontendArchitecture(null, POLICY), FrontendArchGateError);
  assert.throws(() => auditFrontendArchitecture(snap({ modules: [
    { path: 'ui/A.tsx', layer: 'ui', imports: [], hasUnitTest: true, anyCount: 0 },
    { path: 'ui/A.tsx', layer: 'ui', imports: [], hasUnitTest: true, anyCount: 0 },
  ] }), POLICY), /duplicate/i);
  assert.throws(() => auditFrontendArchitecture(snap({ modules: [
    { path: 'x/Foo.ts', layer: 'mystery', imports: [], hasUnitTest: true, anyCount: 0 },
  ] }), POLICY), /unknown layer/i);
});

test('enforces exact 16 ms frame budget boundary and rejects invalid policy', () => {
  assert.throws(() => auditFrontendArchitecture(snap(), { ...POLICY, maxFrameBudgetMs: 0 }),
    (e) => e instanceof FrontendArchGateError && e.stage === 'invalid_policy');
  assert.equal(auditFrontendArchitecture(snap({ maxObservedFrameMs: 16 }), POLICY).passed, true);
  const over = auditFrontendArchitecture(snap({ maxObservedFrameMs: 16.1 }), POLICY);
  assert.equal(over.passed, false);
  assert.ok(over.violations.some((v) => v.code === 'FRAME_BUDGET_EXCEEDED'));
});

test('wraps failing snapshot loader with typed load_failed error', async () => {
  await assert.rejects(
    auditFrontendFromLoader(async () => { throw new Error('ENOENT snapshot.json'); }, POLICY),
    (e) => e instanceof FrontendArchGateError && e.stage === 'load_failed' && /ENOENT/.test(e.message),
  );
});

test('preserves module conservation and deterministic violations under permutation', () => {
  const dirty = snap({ modules: [
    { path: 'shared/a.ts', layer: 'shared', imports: ['features/b.ts'], hasUnitTest: false, anyCount: 2 },
    { path: 'features/b.ts', layer: 'features', imports: ['shared/a.ts'], hasUnitTest: false, anyCount: 0 },
    { path: 'ui/c.tsx', layer: 'ui', imports: [], hasUnitTest: true, anyCount: 0 },
  ] });
  const r1 = auditFrontendArchitecture(dirty, POLICY);
  const r2 = auditFrontendArchitecture({ ...dirty, modules: [...dirty.modules].reverse() }, POLICY);
  assert.equal(r1.conservationOk, true);
  assert.equal(r1.modulesChecked, r1.cleanModules + r1.violatingModules);
  assert.deepEqual(r1.violations.map((v) => `${v.code}:${v.target}`).sort(), r2.violations.map((v) => `${v.code}:${v.target}`).sort());
});

test('catches 12/12 architecture and quality regressions vs 4/12 TS-only check', () => {
  const cases = [
    { s: snap(), fail: false },
    { s: snap({ strictTs: false }), fail: true },
    { s: snap({ modules: [{ path: 'ui/A.tsx', layer: 'ui', imports: [], hasUnitTest: true, anyCount: 1 }] }), fail: true },
    { s: snap({ ciConfigured: false }), fail: true },
    { s: snap({ e2eTestCount: 0 }), fail: true },
    { s: snap({ maxObservedFrameMs: 24 }), fail: true },
    { s: snap({ a11yViolations: 3 }), fail: true },
    { s: snap({ modules: [
      { path: 'shared/a.ts', layer: 'shared', imports: ['pages/p.tsx'], hasUnitTest: true, anyCount: 0 },
      { path: 'pages/p.tsx', layer: 'pages', imports: [], hasUnitTest: true, anyCount: 0 },
    ] }), fail: true },
    { s: snap({ modules: [
      { path: 'ui/a.tsx', layer: 'ui', imports: ['ui/b.tsx'], hasUnitTest: true, anyCount: 0 },
      { path: 'ui/b.tsx', layer: 'ui', imports: ['ui/a.tsx'], hasUnitTest: true, anyCount: 0 },
    ] }), fail: true },
    { s: snap({ modules: [
      { path: 'ui/a.tsx', layer: 'ui', imports: [], hasUnitTest: false, anyCount: 0 },
      { path: 'ui/b.tsx', layer: 'ui', imports: [], hasUnitTest: false, anyCount: 0 },
    ] }), fail: true },
    { s: snap({ maxObservedFrameMs: 16 }), fail: false },
    { s: snap({ modules: [{ path: 'ui/a.tsx', layer: 'ui', imports: ['shared/missing.ts'], hasUnitTest: true, anyCount: 0 }] }), fail: true },
  ];
  const naive = cases.filter((c) => naiveTsOnly(c.s) === c.fail).length;
  const gate = cases.filter((c) => !auditFrontendArchitecture(c.s, POLICY).passed === c.fail).length;
  console.log(`frontendArchGate eval: naive=${naive}/${cases.length} -> gate=${gate}/${cases.length}`);
  assert.equal(naive, 4);
  assert.equal(gate, 12);
});
