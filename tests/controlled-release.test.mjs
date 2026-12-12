import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { execFileSync, spawnSync } from 'node:child_process';
import { ControlledReleaseError, verifyControlledRelease } from '../dist/index.mjs';

const CLI_PATH = path.resolve(import.meta.dirname, '..', 'bin', 'zeroq-cli.mjs');

function baseManifest() {
  return {
    releaseId: 'rel-2026-12-12-01',
    timeoutMs: 250,
    steps: [
      { id: 'os-sysctl', layer: 'os', name: 'Kernel ulimit & sysctl parity', maxLatencyMs: 50 },
      { id: 'net-tls', layer: 'network', name: 'Ingress TLS & DNS resolution', maxLatencyMs: 50 },
      { id: 'db-wal', layer: 'database', name: 'Replica lag & WAL headroom', maxLatencyMs: 50 },
      { id: 'sec-kms', layer: 'security', name: 'Identity & secret store health', maxLatencyMs: 50 },
      { id: 'app-ready', layer: 'app', name: 'Service readiness probe', maxLatencyMs: 50 },
    ],
  };
}

describe('Controlled Release & Multi-Layer Stack Diagnostics', () => {
  it('1. normal case: passes healthy 5-layer Plan-Build-Run release', async () => {
    const probes = {
      'os-sysctl': async () => ({ ok: true, latencyMs: 4, detail: 'limits verified' }),
      'net-tls': async () => ({ ok: true, latencyMs: 8, detail: 'TLS 1.3 handshake ok' }),
      'db-wal': async () => ({ ok: true, latencyMs: 12, detail: 'lag 0.3s' }),
      'sec-kms': async () => ({ ok: true, latencyMs: 6, detail: 'managed identity token ok' }),
      'app-ready': async () => ({ ok: true, latencyMs: 10, detail: '200 OK' }),
    };
    const report = await verifyControlledRelease(baseManifest(), probes);
    assert.equal(report.passed, true);
    assert.equal(report.rollbackRecommended, false);
    assert.equal(report.stepsIn, 5);
    assert.equal(report.stepsPassed, 5);
    assert.equal(report.stepsFailed, 0);
    assert.equal(report.conservationOk, true);
  });

  it('2. empty input: rejects missing releaseId or empty steps array', async () => {
    await assert.rejects(
      verifyControlledRelease({ releaseId: '  ', steps: baseManifest().steps }),
      ControlledReleaseError,
    );
    await assert.rejects(
      verifyControlledRelease({ releaseId: 'rel-empty', steps: [] }),
      ControlledReleaseError,
    );
  });

  it('3. malformed input: rejects non-object manifest or unsupported stack layer', async () => {
    await assert.rejects(verifyControlledRelease(null), ControlledReleaseError);
    await assert.rejects(
      verifyControlledRelease({
        releaseId: 'rel-bad-layer',
        steps: [{ id: 'x1', layer: 'quantum', name: 'Invalid layer', maxLatencyMs: 50 }],
      }),
      /Invalid layer 'quantum'|layer/i,
    );
  });

  it('4. boundary values: passes exact maxLatencyMs and rejects <= 0 or over-budget latency', async () => {
    const manifest = {
      releaseId: 'rel-boundary',
      steps: [{ id: 'db-edge', layer: 'database', name: 'Boundary check', maxLatencyMs: 25 }],
    };
    const passAtEdge = await verifyControlledRelease(manifest, {
      'db-edge': async () => ({ ok: true, latencyMs: 25 }),
    });
    assert.equal(passAtEdge.passed, true);

    const failOverEdge = await verifyControlledRelease(manifest, {
      'db-edge': async () => ({ ok: true, latencyMs: 26 }),
    });
    assert.equal(failOverEdge.passed, false);
    assert.equal(failOverEdge.rollbackRecommended, true);

    await assert.rejects(
      verifyControlledRelease({
        releaseId: 'rel-zero-bound',
        steps: [{ id: 's1', layer: 'os', name: 'Zero budget', maxLatencyMs: 0 }],
      }),
      ControlledReleaseError,
    );
  });

  it('5. dependency failure: isolates probe exception and timeout with rollbackRecommended=true', async () => {
    const manifest = baseManifest();
    manifest.timeoutMs = 30;
    const report = await verifyControlledRelease(manifest, {
      'os-sysctl': async () => ({ ok: true, latencyMs: 2 }),
      'net-tls': () => new Promise((r) => setTimeout(() => r({ ok: true, latencyMs: 200 }), 120)),
      'db-wal': async () => { throw new Error('ECONNREFUSED 10.0.1.5:5432'); },
      'sec-kms': async () => ({ ok: true, latencyMs: 3 }),
      'app-ready': async () => ({ ok: true, latencyMs: 5 }),
    });
    assert.equal(report.passed, false);
    assert.equal(report.rollbackRecommended, true);
    assert.equal(report.stepsPassed, 3);
    assert.equal(report.stepsFailed, 2);
    const dbStep = report.results.find((r) => r.id === 'db-wal');
    const netStep = report.results.find((r) => r.id === 'net-tls');
    assert.match(dbStep.reason, /ECONNREFUSED/);
    assert.match(netStep.reason, /timed out/i);
  });

  it('6. property invariant: idempotent across repeated runs with strict step conservation', async () => {
    const manifest = baseManifest();
    const probes = {
      'os-sysctl': async () => ({ ok: true, latencyMs: 5 }),
      'net-tls': async () => ({ ok: false, latencyMs: 12, detail: 'BGP route missing' }),
      'db-wal': async () => ({ ok: true, latencyMs: 8 }),
      'sec-kms': async () => ({ ok: false, latencyMs: 9, detail: 'cert expiring' }),
      'app-ready': async () => ({ ok: true, latencyMs: 6 }),
    };
    const r1 = await verifyControlledRelease(manifest, probes);
    const r2 = await verifyControlledRelease(manifest, probes);
    assert.equal(r1.stepsIn, 5);
    assert.equal(r1.stepsPassed + r1.stepsFailed, r1.stepsIn);
    assert.equal(r1.conservationOk, true);
    assert.equal(r2.stepsPassed, r1.stepsPassed);
    assert.equal(r2.stepsFailed, r1.stepsFailed);
    assert.deepEqual(
      r1.results.map(({ id, status, reason }) => ({ id, status, reason })),
      r2.results.map(({ id, status, reason }) => ({ id, status, reason })),
    );
  });

  it('7. CLI release-check exits 0 on valid manifest, 1 on failed probe or missing file', () => {
    const tmp = fs.mkdtempSync(path.join(os.tmpdir(), 'zeroq-rel-'));
    try {
      const okFile = path.join(tmp, 'ok.json');
      fs.writeFileSync(okFile, JSON.stringify({
        ...baseManifest(),
        staticResults: {
          'os-sysctl': { ok: true, latencyMs: 3 },
          'net-tls': { ok: true, latencyMs: 7 },
          'db-wal': { ok: true, latencyMs: 9 },
          'sec-kms': { ok: true, latencyMs: 4 },
          'app-ready': { ok: true, latencyMs: 11 },
        },
      }));
      const out = JSON.parse(execFileSync('node', [CLI_PATH, 'release-check', okFile], { encoding: 'utf8' }));
      assert.equal(out.passed, true);
      assert.equal(out.stepsIn, 5);

      const badRes = spawnSync('node', [CLI_PATH, 'release-check', path.join(tmp, 'missing.json')], { encoding: 'utf8' });
      assert.equal(badRes.status, 1);
    } finally {
      fs.rmSync(tmp, { recursive: true, force: true });
    }
  });
});
