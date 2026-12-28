/**
 * Frontend Architecture & Quality Gate
 * Audits layered TypeScript/React snapshots for strict typing, import boundaries,
 * circular dependencies, test coverage, frame budgets, and accessibility.
 */

export interface FrontendModuleSpec {
  path: string;
  layer: string;
  imports: string[];
  hasUnitTest: boolean;
  anyCount: number;
}
export interface FrontendSnapshot {
  strictTs: boolean;
  ciConfigured: boolean;
  e2eTestCount: number;
  maxObservedFrameMs: number;
  a11yViolations: number;
  modules: FrontendModuleSpec[];
}
export interface FrontendArchPolicy {
  layerOrder: string[];
  requireStrictTs?: boolean;
  requireCiPipeline?: boolean;
  requireE2eTests?: boolean;
  maxAnyCount?: number;
  minUnitTestRatio?: number;
  maxFrameBudgetMs?: number;
  maxA11yViolations?: number;
}
export type ArchViolationCode =
  | 'STRICT_TS_DISABLED' | 'ANY_COUNT_EXCEEDED' | 'CI_NOT_CONFIGURED'
  | 'E2E_TESTS_MISSING' | 'UNIT_TEST_RATIO_LOW' | 'FRAME_BUDGET_EXCEEDED'
  | 'A11Y_VIOLATIONS' | 'LAYER_BOUNDARY_VIOLATION' | 'UNRESOLVED_IMPORT' | 'CIRCULAR_DEPENDENCY';
export interface ArchViolation { code: ArchViolationCode; target: string; message: string }
export interface FrontendArchReport {
  passed: boolean;
  modulesChecked: number;
  cleanModules: number;
  violatingModules: number;
  conservationOk: boolean;
  unitTestRatio: number;
  violations: ArchViolation[];
}
export type FrontendArchErrorStage = 'invalid_input' | 'invalid_policy' | 'load_failed';
export class FrontendArchGateError extends Error {
  readonly stage: FrontendArchErrorStage;
  constructor(stage: FrontendArchErrorStage, message: string) {
    super(message);
    this.name = 'FrontendArchGateError';
    this.stage = stage;
  }
}
export type FrontendSnapshotLoader = () => FrontendSnapshot | Promise<FrontendSnapshot>;

function validatePolicy(policy: FrontendArchPolicy): Map<string, number> {
  if (!policy || !Array.isArray(policy.layerOrder) || policy.layerOrder.length === 0) {
    throw new FrontendArchGateError('invalid_policy', 'layerOrder must be a non-empty array.');
  }
  const maxFrame = policy.maxFrameBudgetMs ?? 16;
  const maxAny = policy.maxAnyCount ?? 0;
  const maxA11y = policy.maxA11yViolations ?? 0;
  const minRatio = policy.minUnitTestRatio ?? 0;
  if (!Number.isFinite(maxFrame) || maxFrame <= 0) {
    throw new FrontendArchGateError('invalid_policy', 'maxFrameBudgetMs must be > 0.');
  }
  if (!Number.isFinite(maxAny) || maxAny < 0 || !Number.isFinite(maxA11y) || maxA11y < 0 || !Number.isFinite(minRatio) || minRatio < 0 || minRatio > 1) {
    throw new FrontendArchGateError('invalid_policy', 'Invalid policy threshold.');
  }
  const ranks = new Map<string, number>();
  policy.layerOrder.forEach((layer, idx) => {
    if (typeof layer !== 'string' || !layer.trim()) throw new FrontendArchGateError('invalid_policy', 'Empty layer name.');
    ranks.set(layer, idx);
  });
  return ranks;
}

function validateSnapshot(snap: FrontendSnapshot, ranks: Map<string, number>): Map<string, FrontendModuleSpec> {
  if (!snap || typeof snap !== 'object' || Array.isArray(snap) || !Array.isArray(snap.modules) || snap.modules.length === 0) {
    throw new FrontendArchGateError('invalid_input', 'Snapshot must be an object with non-empty modules.');
  }
  if (!Number.isFinite(snap.maxObservedFrameMs) || snap.maxObservedFrameMs < 0 || !Number.isFinite(snap.e2eTestCount) || snap.e2eTestCount < 0 || !Number.isFinite(snap.a11yViolations) || snap.a11yViolations < 0) {
    throw new FrontendArchGateError('invalid_input', 'Snapshot numeric metrics must be finite and >= 0.');
  }
  const byPath = new Map<string, FrontendModuleSpec>();
  for (const mod of snap.modules) {
    if (!mod || typeof mod.path !== 'string' || !mod.path.trim() || !Array.isArray(mod.imports) || !Number.isFinite(mod.anyCount) || mod.anyCount < 0) {
      throw new FrontendArchGateError('invalid_input', 'Malformed module entry.');
    }
    if (byPath.has(mod.path)) throw new FrontendArchGateError('invalid_input', `Duplicate module path "${mod.path}".`);
    if (!ranks.has(mod.layer)) throw new FrontendArchGateError('invalid_input', `Unknown layer "${mod.layer}".`);
    byPath.set(mod.path, mod);
  }
  return byPath;
}

function findCycleNodes(byPath: Map<string, FrontendModuleSpec>): Set<string> {
  const color = new Map<string, 0 | 1 | 2>();
  const cyclic = new Set<string>();
  const stack: string[] = [];
  const dfs = (node: string): void => {
    color.set(node, 1);
    stack.push(node);
    for (const dep of byPath.get(node)?.imports ?? []) {
      if (!byPath.has(dep)) continue;
      const st = color.get(dep) ?? 0;
      if (st === 1) stack.slice(stack.indexOf(dep)).forEach((p) => cyclic.add(p));
      else if (st === 0) dfs(dep);
    }
    stack.pop();
    color.set(node, 2);
  };
  for (const p of [...byPath.keys()].sort()) if ((color.get(p) ?? 0) === 0) dfs(p);
  return cyclic;
}

export function auditFrontendArchitecture(snapshot: FrontendSnapshot, policy: FrontendArchPolicy): FrontendArchReport {
  const ranks = validatePolicy(policy);
  const byPath = validateSnapshot(snapshot, ranks);
  const violations: ArchViolation[] = [];
  const bad = new Set<string>();
  const maxFrame = policy.maxFrameBudgetMs ?? 16;

  if ((policy.requireStrictTs ?? true) && !snapshot.strictTs) violations.push({ code: 'STRICT_TS_DISABLED', target: 'tsconfig', message: 'Strict mode disabled.' });
  if ((policy.requireCiPipeline ?? true) && !snapshot.ciConfigured) violations.push({ code: 'CI_NOT_CONFIGURED', target: 'ci', message: 'CI not configured.' });
  if ((policy.requireE2eTests ?? true) && snapshot.e2eTestCount < 1) violations.push({ code: 'E2E_TESTS_MISSING', target: 'e2e', message: 'Missing E2E tests.' });
  if (snapshot.maxObservedFrameMs > maxFrame + 1e-12) violations.push({ code: 'FRAME_BUDGET_EXCEEDED', target: 'render', message: `${snapshot.maxObservedFrameMs} ms > ${maxFrame} ms.` });
  if (snapshot.a11yViolations > (policy.maxA11yViolations ?? 0)) violations.push({ code: 'A11Y_VIOLATIONS', target: 'a11y', message: `${snapshot.a11yViolations} a11y violations.` });

  let tested = 0;
  for (const mod of [...byPath.values()].sort((a, b) => a.path.localeCompare(b.path))) {
    if (mod.hasUnitTest) tested += 1;
    if (mod.anyCount > (policy.maxAnyCount ?? 0)) {
      violations.push({ code: 'ANY_COUNT_EXCEEDED', target: mod.path, message: `${mod.anyCount} 'any' usages.` });
      bad.add(mod.path);
    }
    const srcRank = ranks.get(mod.layer)!;
    for (const dep of [...mod.imports].sort()) {
      const target = byPath.get(dep);
      if (!target) {
        violations.push({ code: 'UNRESOLVED_IMPORT', target: `${mod.path}->${dep}`, message: `Missing "${dep}".` });
        bad.add(mod.path);
      } else if (ranks.get(target.layer)! > srcRank) {
        violations.push({ code: 'LAYER_BOUNDARY_VIOLATION', target: `${mod.path}->${dep}`, message: `"${mod.layer}" -> "${target.layer}".` });
        bad.add(mod.path);
      }
    }
  }
  for (const p of [...findCycleNodes(byPath)].sort()) {
    violations.push({ code: 'CIRCULAR_DEPENDENCY', target: p, message: `Cycle at "${p}".` });
    bad.add(p);
  }
  const unitTestRatio = Number((tested / byPath.size).toFixed(4));
  if (unitTestRatio < (policy.minUnitTestRatio ?? 0)) {
    violations.push({ code: 'UNIT_TEST_RATIO_LOW', target: 'tests', message: `Ratio ${unitTestRatio} below ${policy.minUnitTestRatio ?? 0}.` });
  }
  const cleanModules = byPath.size - bad.size;
  return { passed: violations.length === 0, modulesChecked: byPath.size, cleanModules, violatingModules: bad.size, conservationOk: byPath.size === cleanModules + bad.size, unitTestRatio, violations };
}

export async function auditFrontendFromLoader(loader: FrontendSnapshotLoader, policy: FrontendArchPolicy): Promise<FrontendArchReport> {
  let snapshot: FrontendSnapshot;
  try { snapshot = await loader(); } catch (err) {
    throw new FrontendArchGateError('load_failed', `Failed to load snapshot: ${err instanceof Error ? err.message : String(err)}`);
  }
  return auditFrontendArchitecture(snapshot, policy);
}
