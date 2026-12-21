import fs from 'node:fs';
import path from 'node:path';
import { compactMedallionBatch } from '../../dist/index.mjs';

export class AeoGeoAdapterError extends Error {
  constructor(message) {
    super(message);
    this.name = 'AeoGeoAdapterError';
  }
}

export function buildAuditPayload(compaction, options = {}) {
  const websiteUrl = String(options.websiteUrl || '').trim();
  if (!websiteUrl) {
    throw new AeoGeoAdapterError('websiteUrl must be a non-empty URL string');
  }
  let hostname;
  try {
    const parsed = new URL(/^https?:\/\//i.test(websiteUrl) ? websiteUrl : `https://${websiteUrl}`);
    hostname = parsed.hostname.replace(/^www\./, '');
  } catch {
    throw new AeoGeoAdapterError(`websiteUrl is not a valid URL: ${websiteUrl}`);
  }
  if (!hostname) {
    throw new AeoGeoAdapterError(`websiteUrl must contain a hostname: ${websiteUrl}`);
  }

  return {
    websiteUrl,
    domainUrl: hostname,
    compactionSummary: {
      rowsIn: compaction.rowsIn,
      rowsOut: compaction.rowsOut,
      rowsRejected: compaction.rowsRejected,
      duplicatesDropped: compaction.duplicatesDropped,
      conservationOk: Boolean(compaction.conservationOk),
      partitionKeys: Object.keys(compaction.partitions || {}),
    },
  };
}

export async function compactAndSubmitAudit(events, options = {}) {
  if (!Array.isArray(events)) {
    throw new TypeError('events must be an array of message envelopes');
  }
  if (events.length === 0) {
    throw new AeoGeoAdapterError('events must be a non-empty array of message envelopes');
  }
  const businessKeyField =
    typeof options.businessKeyField === 'string' ? options.businessKeyField.trim() : '';
  if (!businessKeyField) {
    throw new AeoGeoAdapterError('businessKeyField must be a non-empty string');
  }

  const rawUrl = options.aeoGeoUrl !== undefined ? options.aeoGeoUrl : process.env.AEO_GEO_URL;
  const baseUrl = typeof rawUrl === 'string' ? rawUrl.trim().replace(/\/+$/, '') : '';
  if (!baseUrl || !/^https?:\/\//i.test(baseUrl)) {
    throw new AeoGeoAdapterError(
      'aeoGeoUrl (or AEO_GEO_URL) must be a valid http(s) base URL for aeo_geo',
    );
  }

  const timeoutMs =
    Number.isFinite(options.timeoutMs) && options.timeoutMs > 0 ? options.timeoutMs : 10000;

  const compaction = compactMedallionBatch(events, {
    businessKeyField,
    partitionStrategy: options.partitionStrategy || 'daily',
    ...(options.maxLateMs !== undefined ? { maxLateMs: options.maxLateMs } : {}),
    ...(options.watermarkMs !== undefined ? { watermarkMs: options.watermarkMs } : {}),
  });
  const payload = buildAuditPayload(compaction, options);

  let resp;
  try {
    resp = await fetch(`${baseUrl}/api/free-audit`, {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify(payload),
      signal: AbortSignal.timeout(timeoutMs),
    });
  } catch (err) {
    throw new AeoGeoAdapterError(
      `aeo_geo /api/free-audit request failed: ${err?.message || String(err)}`,
    );
  }

  const bodyText = await resp.text();
  let audit;
  try {
    audit = JSON.parse(bodyText);
  } catch {
    throw new AeoGeoAdapterError(
      `aeo_geo /api/free-audit returned non-JSON body: ${bodyText.slice(0, 120)}`,
    );
  }

  if (!resp.ok) {
    throw new AeoGeoAdapterError(
      `aeo_geo /api/free-audit HTTP ${resp.status}: ${audit?.error || bodyText.slice(0, 120)}`,
    );
  }
  return { compaction, payload, audit };
}

export async function compactFileAndSubmitAudit(fixturePath, options = {}) {
  const resolved = path.resolve(String(fixturePath || ''));
  if (!resolved || !fs.existsSync(resolved)) {
    throw new AeoGeoAdapterError(`Fixture file not found: ${fixturePath}`);
  }
  let events;
  try {
    events = JSON.parse(fs.readFileSync(resolved, 'utf8'));
  } catch (err) {
    throw new AeoGeoAdapterError(
      `Failed to parse fixture JSON ${resolved}: ${err?.message || String(err)}`,
    );
  }
  return compactAndSubmitAudit(events, options);
}
