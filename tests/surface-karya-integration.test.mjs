import test from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { execFileSync } from 'node:child_process';
import { fileURLToPath } from 'node:url';

const ADAPTER_URL = new URL('../integrations/surface-karya/adapter.mjs', import.meta.url);
const EXAMPLE_PATH = fileURLToPath(new URL('../integrations/surface-karya/example.mjs', import.meta.url));
const FIXTURE_PATH = fileURLToPath(new URL('../integrations/surface-karya/fixtures/events.json', import.meta.url));

function createHarnessDir(mode = 'ok') {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'sk-harness-'));
  const pkgDir = path.join(dir, 'surface_karya');
  fs.mkdirSync(pkgDir);
  fs.writeFileSync(path.join(pkgDir, '__init__.py'), '', 'utf8');
  let cliCode = '';
  if (mode === 'bad_json') {
    cliCode = 'import sys\nprint("NOT-JSON")\nsys.exit(0)\n';
  } else if (mode === 'fail_verify') {
    cliCode = 'import json, sys\nprint(json.dumps({"passed": False, "score": 40, "threshold": 80}))\nsys.exit(1)\n';
  } else {
    cliCode = [
      'import json, sys, pathlib',
      'args = sys.argv[1:]',
      'assert len(args) >= 2 and args[0] == "verify", f"unexpected args: {args}"',
      'payload = json.loads(pathlib.Path(args[1]).read_text(encoding="utf-8"))',
      'valid_types = {"button", "card", "form", "modal", "table", "input", "chart"}',
      'req_ok = all(k in payload and payload[k] is not None for k in ("surface_id", "component_type", "props", "status"))',
      'title_ok = isinstance(payload.get("title"), str) and bool(payload["title"].strip())',
      'type_ok = str(payload.get("component_type", "")).lower() in valid_types',
      'conf = payload.get("confidence_score")',
      'conf_ok = isinstance(conf, (int, float)) and 0.0 <= float(conf) <= 1.0',
      'props_ok = isinstance(payload.get("props"), dict) and not any(k in payload["props"] for k in ("__proto__", "constructor", "prototype"))',
      'score = (20 if req_ok else 0) + (20 if title_ok else 0) + (20 if type_ok else 0) + (20 if conf_ok else 0) + (20 if props_ok else 0)',
      'passed = score >= 80',
      'print(json.dumps({"passed": passed, "score": score, "threshold": 80, "surface_id": payload.get("surface_id")}))',
      'sys.exit(0 if passed else 1)',
    ].join('\n');
  }
  fs.writeFileSync(path.join(pkgDir, 'cli.py'), cliCode, 'utf8');
  return dir;
}

test('ZeroQ + Surface-Karya integration', async (t) => {
  await t.test('normal case: compacts fixture and verifies Generative UI card via surface_karya CLI', async () => {
    const { compactFileAndVerifySurface } = await import(ADAPTER_URL.href);
    const harness = createHarnessDir('ok');
    try {
      const res = compactFileAndVerifySurface(FIXTURE_PATH, {
        businessKeyField: 'order_id',
        partitionStrategy: 'daily',
        surfaceKaryaDir: harness,
      });
      assert.equal(res.compaction.rowsIn, 5);
      assert.equal(res.compaction.rowsOut, 3);
      assert.equal(res.compaction.rowsRejected, 2);
      assert.equal(res.compaction.duplicatesDropped, 1);
      assert.equal(res.compaction.conservationOk, true);
      assert.equal(res.surface.component_type, 'card');
      assert.equal(res.verification.passed, true);
      assert.equal(res.verification.score, 100);

      const cliOut = execFileSync('node', [EXAMPLE_PATH, '--fixture', FIXTURE_PATH], {
        env: { ...process.env, SURFACE_KARYA_DIR: harness },
        encoding: 'utf8',
      });
      const parsed = JSON.parse(cliOut);
      assert.equal(parsed.verification.passed, true);
      assert.equal(parsed.compaction.conservationOk, true);
    } finally {
      fs.rmSync(harness, { recursive: true, force: true });
    }
  });

  await t.test('empty input: rejects empty array with clear error before running CLI', async () => {
    const { compactAndVerifySurface } = await import(ADAPTER_URL.href);
    const harness = createHarnessDir('ok');
    try {
      assert.throws(
        () => compactAndVerifySurface([], { businessKeyField: 'order_id', surfaceKaryaDir: harness }),
        /non-empty array/i,
      );
    } finally {
      fs.rmSync(harness, { recursive: true, force: true });
    }
  });

  await t.test('malformed input: rejects non-array input and empty businessKeyField', async () => {
    const { compactAndVerifySurface } = await import(ADAPTER_URL.href);
    const harness = createHarnessDir('ok');
    try {
      assert.throws(
        () => compactAndVerifySurface({ bad: true }, { businessKeyField: 'order_id', surfaceKaryaDir: harness }),
        TypeError,
      );
      assert.throws(
        () => compactAndVerifySurface([{ id: 'e1', topic: 't', timestamp: 1732924800000, seq: 1, retryCount: 0, payload: { id: 'a' } }], { businessKeyField: ' ', surfaceKaryaDir: harness }),
        /businessKeyField/,
      );
    } finally {
      fs.rmSync(harness, { recursive: true, force: true });
    }
  });

  await t.test('boundary value: honors confidenceScore boundaries [0, 1] and stale watermark edge minAllowedTs - 1', async () => {
    const { compactAndVerifySurface } = await import(ADAPTER_URL.href);
    const harness = createHarnessDir('ok');
    try {
      const batch = [
        { id: 'on-edge', topic: 'ingest.events', timestamp: 10000, seq: 1, retryCount: 0, payload: { id: 'a' } },
        { id: 'too-old', topic: 'ingest.events', timestamp: 9999, seq: 2, retryCount: 0, payload: { id: 'b' } },
      ];
      const okEdge = compactAndVerifySurface(batch, {
        businessKeyField: 'id',
        watermarkMs: 15000,
        maxLateMs: 5000,
        confidenceScore: 0.0,
        surfaceKaryaDir: harness,
      });
      assert.equal(okEdge.compaction.rowsOut, 1);
      assert.equal(okEdge.compaction.watermarkRejected, 1);
      assert.equal(okEdge.surface.confidence_score, 0.0);
      assert.equal(okEdge.verification.passed, true);

      assert.throws(
        () => compactAndVerifySurface(batch, { businessKeyField: 'id', confidenceScore: 1.01, surfaceKaryaDir: harness }),
        RangeError,
      );
    } finally {
      fs.rmSync(harness, { recursive: true, force: true });
    }
  });

  await t.test('dependency failure: throws SurfaceKaryaAdapterError on missing dir, failed verify, or non-JSON stdout', async () => {
    const { compactAndVerifySurface, compactFileAndVerifySurface, SurfaceKaryaAdapterError } = await import(ADAPTER_URL.href);
    const missingDir = path.join(os.tmpdir(), 'definitely-missing-sk-' + Date.now());
    const validBatch = [
      { id: 'e1', topic: 'ingest.events', timestamp: 1732924800000, seq: 1, retryCount: 0, payload: { order_id: 'o1' } },
    ];
    assert.throws(
      () => compactAndVerifySurface(validBatch, { businessKeyField: 'order_id', surfaceKaryaDir: missingDir }),
      SurfaceKaryaAdapterError,
    );
    assert.throws(
      () => compactFileAndVerifySurface(path.join(missingDir, 'events.json'), { businessKeyField: 'order_id', surfaceKaryaDir: missingDir }),
      /not found/i,
    );

    const badJsonHarness = createHarnessDir('bad_json');
    const failHarness = createHarnessDir('fail_verify');
    try {
      assert.throws(
        () => compactAndVerifySurface(validBatch, { businessKeyField: 'order_id', surfaceKaryaDir: badJsonHarness }),
        SurfaceKaryaAdapterError,
      );
      assert.throws(
        () => compactAndVerifySurface(validBatch, { businessKeyField: 'order_id', surfaceKaryaDir: failHarness }),
        SurfaceKaryaAdapterError,
      );
    } finally {
      fs.rmSync(badJsonHarness, { recursive: true, force: true });
      fs.rmSync(failHarness, { recursive: true, force: true });
    }
  });

  await t.test('property holds: rowsIn === rowsOut + rowsRejected and sorted partition keys across multi-day batch', async () => {
    const { compactAndVerifySurface } = await import(ADAPTER_URL.href);
    const harness = createHarnessDir('ok');
    try {
      const batch = [
        { id: 'd2', topic: 'stream', timestamp: 1733011200000, seq: 1, retryCount: 0, payload: { order_id: 'o2' } },
        { id: 'd1', topic: 'stream', timestamp: 1732924800000, seq: 1, retryCount: 0, payload: { order_id: 'o1' } },
        { id: 'd1', topic: 'stream', timestamp: 1732924800000, seq: 1, retryCount: 1, payload: { order_id: 'o1' } },
        { id: 'bad', topic: 'stream', timestamp: 1732924800000, seq: 2, retryCount: 0, payload: {} },
      ];
      const res = compactAndVerifySurface(batch, { businessKeyField: 'order_id', surfaceKaryaDir: harness });
      assert.equal(res.compaction.rowsIn, res.compaction.rowsOut + res.compaction.rowsRejected);
      assert.deepEqual(res.surface.props.partitionKeys, ['2024-11-30', '2024-12-01']);
      assert.equal(res.verification.passed, true);
    } finally {
      fs.rmSync(harness, { recursive: true, force: true });
    }
  });
});
