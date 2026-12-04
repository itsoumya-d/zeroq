// Copyright (c) 2024-2026 Soumya Debnath. All Rights Reserved.
// Dual-licensed: AGPL-3.0-or-later OR Commercial License (see LICENSE / COMMERCIAL_LICENSE.md).

import {
  MedallionStreamOptions,
  QuarantineRecord,
  Scd2DimensionRecord,
  SilverRecord,
  processMedallionStream,
} from './lakehouse-medallion';
import { Message } from './types';

export interface NumericBounds {
  min?: number;
  max?: number;
}

export interface CompactionOptions extends MedallionStreamOptions {
  watermarkMs?: number;
  maxLateMs?: number;
  numericBounds?: Record<string, NumericBounds>;
}

export interface CompactionCheckpoint<T extends Record<string, unknown> = Record<string, unknown>> {
  seenMessageIds: string[];
  highWatermarkMs: number;
  goldDimensions: Scd2DimensionRecord<T>[];
}

export interface RejectedRecord extends QuarantineRecord {
  stage: 'dedup' | 'watermark' | 'schema' | 'bounds';
}

export interface CompactionResult<T extends Record<string, unknown> = Record<string, unknown>> {
  rowsIn: number;
  rowsOut: number;
  rowsRejected: number;
  duplicatesDropped: number;
  watermarkRejected: number;
  schemaQuarantined: number;
  conservationOk: boolean;
  elapsedMs: number;
  highWatermarkMs: number;
  partitions: Record<string, SilverRecord<T>[]>;
  goldDimensions: Scd2DimensionRecord<T>[];
  rejected: RejectedRecord[];
  checkpoint: CompactionCheckpoint<T>;
}

export function compactMedallionBatch<T extends Record<string, unknown> = Record<string, unknown>>(
  messages: Message[],
  options: CompactionOptions,
  checkpoint?: CompactionCheckpoint<T>
): CompactionResult<T> {
  const t0 = performance.now();
  if (!Array.isArray(messages)) {
    throw new TypeError('messages parameter must be an array of Message objects');
  }
  if (!options || typeof options !== 'object' || typeof options.businessKeyField !== 'string' || !options.businessKeyField.trim()) {
    throw new TypeError('CompactionOptions requires a valid non-empty businessKeyField');
  }
  const strategy = options.partitionStrategy || 'daily';
  if (strategy !== 'daily' && strategy !== 'hourly') {
    throw new TypeError(`Unsupported partitionStrategy '${String(strategy)}' (use 'daily' or 'hourly')`);
  }
  if (options.maxLateMs !== undefined && (!Number.isFinite(options.maxLateMs) || options.maxLateMs < 0)) {
    throw new RangeError('maxLateMs must be a non-negative finite number');
  }
  if (options.watermarkMs !== undefined && (!Number.isFinite(options.watermarkMs) || options.watermarkMs < 0)) {
    throw new RangeError('watermarkMs must be a non-negative finite number');
  }

  let highWatermarkMs = checkpoint?.highWatermarkMs ?? 0;
  if (options.watermarkMs !== undefined) {
    highWatermarkMs = Math.max(highWatermarkMs, options.watermarkMs);
  } else {
    for (const msg of messages) {
      if (msg && typeof msg === 'object' && typeof msg.timestamp === 'number' && Number.isFinite(msg.timestamp) && msg.timestamp > 0) {
        highWatermarkMs = Math.max(highWatermarkMs, msg.timestamp);
      }
    }
  }

  const seenIds = new Set<string>(checkpoint?.seenMessageIds ?? []);
  const minAllowedTs = options.maxLateMs !== undefined ? highWatermarkMs - options.maxLateMs : -Infinity;
  const rejected: RejectedRecord[] = [];
  const candidates: Message[] = [];
  let duplicatesDropped = 0;
  let watermarkRejected = 0;
  let schemaQuarantined = 0;

  for (let i = 0; i < messages.length; i++) {
    const msg = messages[i];
    if (!msg || typeof msg !== 'object' || Array.isArray(msg) || typeof msg.id !== 'string' || !msg.id.trim()) {
      schemaQuarantined++;
      rejected.push({ message_id: `idx_${i}`, reason: 'malformed_message_envelope', timestamp: Date.now(), raw_payload: msg, stage: 'schema' });
      continue;
    }
    if (seenIds.has(msg.id)) {
      duplicatesDropped++;
      rejected.push({ message_id: msg.id, reason: 'duplicate_message_id', timestamp: typeof msg.timestamp === 'number' ? msg.timestamp : Date.now(), raw_payload: msg.payload, stage: 'dedup' });
      continue;
    }
    seenIds.add(msg.id);

    const ts = typeof msg.timestamp === 'number' && Number.isFinite(msg.timestamp) ? msg.timestamp : NaN;
    if (options.maxLateMs !== undefined && (!Number.isFinite(ts) || ts < minAllowedTs)) {
      watermarkRejected++;
      rejected.push({ message_id: msg.id, reason: 'stale_watermark', timestamp: Number.isFinite(ts) ? ts : 0, raw_payload: msg.payload, stage: 'watermark' });
      continue;
    }

    if (options.numericBounds && msg.payload && typeof msg.payload === 'object' && !Array.isArray(msg.payload)) {
      const payload = msg.payload as Record<string, unknown>;
      const badField = Object.entries(options.numericBounds).find(([field, b]) => {
        const val = payload[field];
        if (typeof val !== 'number' || !Number.isFinite(val)) return true;
        if (b.min !== undefined && val < b.min) return true;
        return b.max !== undefined && val > b.max;
      });
      if (badField) {
        schemaQuarantined++;
        rejected.push({ message_id: msg.id, reason: `out_of_bounds_${badField[0]}`, timestamp: Number.isFinite(ts) ? ts : Date.now(), raw_payload: msg.payload, stage: 'bounds' });
        continue;
      }
    }
    candidates.push(msg);
  }

  const medallion = processMedallionStream<T>(candidates, { ...options, partitionStrategy: strategy }, checkpoint?.goldDimensions);
  for (const q of medallion.quarantine_records) {
    schemaQuarantined++;
    rejected.push({ ...q, stage: 'schema' });
  }

  const partitions: Record<string, SilverRecord<T>[]> = {};
  const sortedKeys = Array.from(new Set(medallion.silver_records.map((r) => r._partition_key))).sort();
  for (const k of sortedKeys) partitions[k] = [];
  for (const rec of medallion.silver_records) partitions[rec._partition_key].push(rec);

  const rowsIn = messages.length;
  const rowsOut = medallion.silver_records.length;
  const rowsRejected = rejected.length;

  return {
    rowsIn,
    rowsOut,
    rowsRejected,
    duplicatesDropped,
    watermarkRejected,
    schemaQuarantined,
    conservationOk: rowsIn === rowsOut + rowsRejected,
    elapsedMs: Math.round((performance.now() - t0) * 1000) / 1000,
    highWatermarkMs,
    partitions,
    goldDimensions: medallion.gold_scd2_records,
    rejected,
    checkpoint: { seenMessageIds: Array.from(seenIds), highWatermarkMs, goldDimensions: medallion.gold_scd2_records },
  };
}
