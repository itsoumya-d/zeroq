import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { execFileSync } from 'node:child_process';
import { compactMedallionBatch } from '../../dist/index.mjs';

export class SurfaceKaryaAdapterError extends Error {
  constructor(message) {
    super(message);
    this.name = 'SurfaceKaryaAdapterError';
  }
}

export function resolveSurfaceKaryaDir(explicitDir) {
  const candidate = path.resolve(
    explicitDir || process.env.SURFACE_KARYA_DIR || path.resolve(process.cwd(), '../surface-karya'),
  );
  const cliPath = path.join(candidate, 'surface_karya', 'cli.py');
  if (!fs.existsSync(cliPath)) {
    throw new SurfaceKaryaAdapterError(
      `surface-karya CLI not found at ${candidate}. Set SURFACE_KARYA_DIR to a local clone of itsoumya-d/surface-karya.`,
    );
  }
  return candidate;
}

export function buildSurfaceEnvelope(compaction, options = {}) {
  const rawConf = options.confidenceScore ?? (compaction.conservationOk ? 1.0 : 0.0);
  if (typeof rawConf !== 'number' || Number.isNaN(rawConf) || rawConf < 0 || rawConf > 1) {
    throw new RangeError(`confidenceScore must be in [0, 1], got ${rawConf}`);
  }
  const title = (options.title || 'ZeroQ Batch Compaction Summary').trim().replace(/\s+/g, ' ');
  return {
    surface_id: options.surfaceId || 'zeroq-compaction-card',
    component_type: 'card',
    title,
    status: compaction.conservationOk ? 'ready' : 'degraded',
    confidence_score: rawConf,
    props: {
      rowsIn: compaction.rowsIn,
      rowsOut: compaction.rowsOut,
      rowsRejected: compaction.rowsRejected,
      duplicatesDropped: compaction.duplicatesDropped,
      conservationOk: compaction.conservationOk,
      partitionKeys: Object.keys(compaction.partitions),
    },
  };
}

export function compactAndVerifySurface(events, options = {}) {
  if (!Array.isArray(events)) {
    throw new TypeError('events must be an array of message envelopes');
  }
  if (events.length === 0) {
    throw new Error('events must be a non-empty array of message envelopes');
  }
  const businessKeyField = typeof options.businessKeyField === 'string' ? options.businessKeyField.trim() : '';
  if (!businessKeyField) {
    throw new Error('businessKeyField must be a non-empty string');
  }
  const confidenceScore = options.confidenceScore ?? undefined;
  if (
    confidenceScore !== undefined &&
    (typeof confidenceScore !== 'number' || Number.isNaN(confidenceScore) || confidenceScore < 0 || confidenceScore > 1)
  ) {
    throw new RangeError(`confidenceScore must be in [0, 1], got ${confidenceScore}`);
  }

  const compaction = compactMedallionBatch(events, {
    businessKeyField,
    partitionStrategy: options.partitionStrategy || 'daily',
    ...(options.maxLateMs !== undefined ? { maxLateMs: options.maxLateMs } : {}),
    ...(options.watermarkMs !== undefined ? { watermarkMs: options.watermarkMs } : {}),
  });
  const surface = buildSurfaceEnvelope(compaction, options);

  const skDir = resolveSurfaceKaryaDir(options.surfaceKaryaDir);
  const tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), 'zeroq-sk-'));
  const payloadFile = path.join(tmpDir, 'surface.json');
  try {
    fs.writeFileSync(payloadFile, JSON.stringify(surface, null, 2), 'utf8');
    const pythonBin = process.env.PYTHON_BIN || 'python3';
    const existingPyPath = process.env.PYTHONPATH ? `${skDir}${path.delimiter}${process.env.PYTHONPATH}` : skDir;
    let rawOut;
    try {
      rawOut = execFileSync(pythonBin, ['-m', 'surface_karya.cli', 'verify', payloadFile], {
        cwd: skDir,
        env: { ...process.env, PYTHONPATH: existingPyPath },
        encoding: 'utf8',
        timeout: options.timeoutMs ?? 15000,
        stdio: ['ignore', 'pipe', 'pipe'],
      });
    } catch (err) {
      const detail = err?.stderr || err?.stdout || err?.message || String(err);
      throw new SurfaceKaryaAdapterError(`surface-karya verify failed: ${String(detail).trim()}`);
    }
    let verification;
    try {
      verification = JSON.parse(rawOut);
    } catch {
      throw new SurfaceKaryaAdapterError(`surface-karya CLI returned malformed JSON: ${rawOut.slice(0, 120)}`);
    }
    if (!verification?.passed) {
      throw new SurfaceKaryaAdapterError(
        `surface-karya verification rejected payload (score=${verification?.score ?? 'unknown'})`,
      );
    }
    return { compaction, surface, verification };
  } finally {
    fs.rmSync(tmpDir, { recursive: true, force: true });
  }
}

export function compactFileAndVerifySurface(eventsPath, options = {}) {
  const resolved = path.resolve(eventsPath || '');
  if (!eventsPath || !fs.existsSync(resolved)) {
    throw new Error(`events fixture file not found: ${eventsPath}`);
  }
  let parsed;
  try {
    parsed = JSON.parse(fs.readFileSync(resolved, 'utf8'));
  } catch (err) {
    throw new Error(`invalid JSON in ${eventsPath}: ${err instanceof Error ? err.message : String(err)}`);
  }
  return compactAndVerifySurface(parsed, options);
}
