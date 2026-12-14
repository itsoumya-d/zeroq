import fs from 'node:fs';
import path from 'node:path';
import { compactMedallionBatch } from '../../dist/index.mjs';

export class CertiFlowAdapterError extends Error {
  constructor(message) {
    super(message);
    this.name = 'CertiFlowAdapterError';
  }
}

export function buildVerificationPayload(compaction, options = {}) {
  const controlId = String(options.controlId || 'CC7.2').trim();
  const controlName = String(options.controlName || 'Pipeline Medallion Compaction & Lineage Conservation').trim();
  if (!controlId || !controlName) {
    throw new CertiFlowAdapterError('controlId and controlName must be non-empty strings');
  }
  return {
    controlId,
    controlName,
    configData: {
      rowsIn: compaction.rowsIn,
      rowsOut: compaction.rowsOut,
      rowsRejected: compaction.rowsRejected,
      duplicatesDropped: compaction.duplicatesDropped,
      conservationOk: Boolean(compaction.conservationOk),
      partitionKeys: Object.keys(compaction.partitions || {}),
    },
  };
}

export async function compactAndVerifyCompliance(events, options = {}) {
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

  const rawUrl = options.certiflowUrl !== undefined ? options.certiflowUrl : process.env.CERTIFLOW_AI_URL;
  const baseUrl = typeof rawUrl === 'string' ? rawUrl.trim().replace(/\/+$/, '') : '';
  if (!baseUrl || !/^https?:\/\//i.test(baseUrl)) {
    throw new CertiFlowAdapterError(
      'certiflowUrl (or CERTIFLOW_AI_URL) must be a valid http(s) base URL for certiflow-ai',
    );
  }

  const timeoutMs = Number.isFinite(options.timeoutMs) && options.timeoutMs > 0 ? options.timeoutMs : 10000;
  const compaction = compactMedallionBatch(events, {
    businessKeyField,
    partitionStrategy: options.partitionStrategy || 'daily',
    ...(options.maxLateMs !== undefined ? { maxLateMs: options.maxLateMs } : {}),
    ...(options.watermarkMs !== undefined ? { watermarkMs: options.watermarkMs } : {}),
  });
  const payload = buildVerificationPayload(compaction, options);

  let resp;
  try {
    resp = await fetch(`${baseUrl}/api/verify`, {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify(payload),
      signal: AbortSignal.timeout(timeoutMs),
    });
  } catch (err) {
    throw new CertiFlowAdapterError(`certiflow-ai /api/verify request failed: ${err?.message || String(err)}`);
  }

  const bodyText = await resp.text();
  let verification;
  try {
    verification = JSON.parse(bodyText);
  } catch {
    throw new CertiFlowAdapterError(`certiflow-ai /api/verify returned non-JSON body: ${bodyText.slice(0, 120)}`);
  }

  if (!resp.ok) {
    throw new CertiFlowAdapterError(
      `certiflow-ai /api/verify HTTP ${resp.status}: ${verification?.error || bodyText.slice(0, 120)}`,
    );
  }
  if (!verification || verification.status !== 'pass') {
    throw new CertiFlowAdapterError(
      `certiflow-ai compliance verification did not pass: status=${verification?.status ?? 'missing'}`,
    );
  }
  return { compaction, payload, verification };
}

export async function compactFileAndVerifyCompliance(fixturePath, options = {}) {
  const resolved = path.resolve(String(fixturePath || ''));
  if (!resolved || !fs.existsSync(resolved)) {
    throw new CertiFlowAdapterError(`Fixture file not found: ${fixturePath}`);
  }
  let events;
  try {
    events = JSON.parse(fs.readFileSync(resolved, 'utf8'));
  } catch (err) {
    throw new CertiFlowAdapterError(`Failed to parse fixture JSON ${resolved}: ${err?.message || String(err)}`);
  }
  return compactAndVerifyCompliance(events, options);
}
