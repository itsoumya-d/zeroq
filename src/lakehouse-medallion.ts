// Copyright (c) 2024-2026 Soumya Debnath. All Rights Reserved.
import { Message } from './types';

export interface MedallionStreamOptions {
  businessKeyField: string;
  timestampField?: string;
  partitionStrategy?: 'daily' | 'hourly';
  requiredFields?: string[];
}

export interface BronzeRecord<T = unknown> {
  _ingested_at: number;
  _partition_key: string;
  _raw_payload: T;
  _message_id: string;
  _topic: string;
}

export interface SilverRecord<T = Record<string, unknown>> {
  _record_id: string;
  _business_key: string;
  _partition_key: string;
  _processed_at: number;
  data: T;
}

export interface Scd2DimensionRecord<T = Record<string, unknown>> {
  _surrogate_key: string;
  _business_key: string;
  _effective_from: string;
  _effective_to: string | null;
  _is_current: boolean;
  _version: number;
  _state_hash: string;
  data: T;
}

export interface QuarantineRecord {
  message_id: string;
  reason: string;
  timestamp: number;
  raw_payload?: unknown;
}

export interface MedallionBatchResult<T = Record<string, unknown>> {
  bronze_count: number;
  silver_records: SilverRecord<T>[];
  gold_scd2_records: Scd2DimensionRecord<T>[];
  quarantine_records: QuarantineRecord[];
}

function computeDeterministicHash(content: string): string {
  let h1 = 0xdeadbeef ^ 0;
  let h2 = 0x41c6ce57 ^ 0;
  for (let i = 0; i < content.length; i++) {
    const ch = content.charCodeAt(i);
    h1 = Math.imul(h1 ^ ch, 2654435761);
    h2 = Math.imul(h2 ^ ch, 1597334677);
  }
  h1 = Math.imul(h1 ^ (h1 >>> 16), 2246822507) ^ Math.imul(h2 ^ (h2 >>> 13), 3266489909);
  h2 = Math.imul(h2 ^ (h2 >>> 16), 2246822507) ^ Math.imul(h1 ^ (h1 >>> 13), 3266489909);
  return (4294967296 * (2097151 & h2) + (h1 >>> 0)).toString(16).padStart(16, '0');
}

function formatPartitionDate(ts: number, strategy: 'daily' | 'hourly'): string {
  const d = new Date(ts);
  const yyyy = d.getUTCFullYear();
  const mm = String(d.getUTCMonth() + 1).padStart(2, '0');
  const dd = String(d.getUTCDate()).padStart(2, '0');
  if (strategy === 'hourly') {
    return `${yyyy}-${mm}-${dd}T${String(d.getUTCHours()).padStart(2, '0')}:00:00Z`;
  }
  return `${yyyy}-${mm}-${dd}`;
}

function computeStateHash(payload: Record<string, unknown>): string {
  const sortedKeys = Object.keys(payload).sort();
  const sortedObj: Record<string, unknown> = {};
  for (const k of sortedKeys) sortedObj[k] = payload[k];
  return computeDeterministicHash(JSON.stringify(sortedObj));
}

function resolveTimestampIso(payload: Record<string, unknown>, fallbackTs: number, tsField?: string): string {
  if (tsField && tsField in payload) {
    const val = payload[tsField];
    if (typeof val === 'number' && Number.isFinite(val)) return new Date(val).toISOString();
    if (typeof val === 'string' && !isNaN(Date.parse(val))) return new Date(val).toISOString();
  }
  return new Date(fallbackTs).toISOString();
}

export function processMedallionStream<T extends Record<string, unknown> = Record<string, unknown>>(
  messages: Message[],
  options: MedallionStreamOptions,
  existingDimensions?: Scd2DimensionRecord<T>[]
): MedallionBatchResult<T> {
  if (!options || typeof options !== 'object' || typeof options.businessKeyField !== 'string' || !options.businessKeyField.trim()) {
    throw new TypeError('MedallionStreamOptions requires a valid string businessKeyField');
  }
  if (!Array.isArray(messages)) {
    throw new TypeError('messages parameter must be an array of Message objects');
  }

  const strategy = options.partitionStrategy || 'daily';
  const silverRecords: SilverRecord<T>[] = [];
  const quarantineRecords: QuarantineRecord[] = [];
  let bronzeCount = 0;

  for (const msg of messages) {
    if (!msg || typeof msg !== 'object' || typeof msg.id !== 'string') {
      quarantineRecords.push({
        message_id: (msg && typeof msg === 'object' && typeof (msg as any).id === 'string') ? (msg as any).id : 'unknown',
        reason: 'malformed_message_envelope',
        timestamp: Date.now(),
        raw_payload: msg,
      });
      continue;
    }
    bronzeCount++;
    const msgTs = typeof msg.timestamp === 'number' && Number.isFinite(msg.timestamp) ? msg.timestamp : Date.now();
    const partitionKey = formatPartitionDate(msgTs, strategy);

    if (!msg.payload || typeof msg.payload !== 'object' || Array.isArray(msg.payload)) {
      quarantineRecords.push({ message_id: msg.id, reason: 'invalid_payload_object', timestamp: msgTs, raw_payload: msg.payload });
      continue;
    }

    const payload = msg.payload as Record<string, unknown>;
    const rawBusinessKey = payload[options.businessKeyField];
    if (rawBusinessKey === undefined || rawBusinessKey === null || String(rawBusinessKey).trim() === '') {
      quarantineRecords.push({ message_id: msg.id, reason: `missing_business_key_${options.businessKeyField}`, timestamp: msgTs, raw_payload: payload });
      continue;
    }

    if (Array.isArray(options.requiredFields)) {
      const missing = options.requiredFields.find((req) => !(req in payload) || payload[req] === undefined || payload[req] === null);
      if (missing) {
        quarantineRecords.push({ message_id: msg.id, reason: `missing_required_field_${missing}`, timestamp: msgTs, raw_payload: payload });
        continue;
      }
    }

    silverRecords.push({ _record_id: msg.id, _business_key: String(rawBusinessKey), _partition_key: partitionKey, _processed_at: Date.now(), data: { ...payload } as T });
  }

  const dimensionsByEntity = new Map<string, Scd2DimensionRecord<T>[]>();
  if (Array.isArray(existingDimensions)) {
    for (const dim of existingDimensions) {
      const arr = dimensionsByEntity.get(dim._business_key) || [];
      arr.push({ ...dim });
      dimensionsByEntity.set(dim._business_key, arr);
    }
  }

  for (const silver of silverRecords) {
    const bKey = silver._business_key;
    const entityDims = dimensionsByEntity.get(bKey) || [];
    const stateHash = computeStateHash(silver.data);
    const effectiveFrom = resolveTimestampIso(silver.data, silver._processed_at, options.timestampField);
    const activeIdx = entityDims.findIndex((d) => d._is_current);

    if (activeIdx >= 0) {
      const activeDim = entityDims[activeIdx];
      if (activeDim._state_hash === stateHash) continue;
      activeDim._effective_to = effectiveFrom;
      activeDim._is_current = false;
      const surrogateKey = computeDeterministicHash(`${bKey}:${effectiveFrom}:${stateHash}`);
      entityDims.push({ _surrogate_key: surrogateKey, _business_key: bKey, _effective_from: effectiveFrom, _effective_to: null, _is_current: true, _version: activeDim._version + 1, _state_hash: stateHash, data: { ...silver.data } });
    } else {
      const surrogateKey = computeDeterministicHash(`${bKey}:${effectiveFrom}:${stateHash}`);
      entityDims.push({ _surrogate_key: surrogateKey, _business_key: bKey, _effective_from: effectiveFrom, _effective_to: null, _is_current: true, _version: 1, _state_hash: stateHash, data: { ...silver.data } });
    }
    dimensionsByEntity.set(bKey, entityDims);
  }

  const allDimensions: Scd2DimensionRecord<T>[] = [];
  for (const dims of dimensionsByEntity.values()) allDimensions.push(...dims);

  return { bronze_count: bronzeCount, silver_records: silverRecords, gold_scd2_records: allDimensions, quarantine_records: quarantineRecords };
}
