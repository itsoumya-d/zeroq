export interface RawDocumentChunk { id: string; source: string; text: string; }
export interface ToolCallSpec { name: string; args: Record<string, unknown>; estimatedCostCents: number; }
export interface RagToolPolicy {
  allowedTools: string[];
  topK?: number;
  maxContextChars?: number;
  maxCostCents: number;
  timeoutMs?: number;
}
export interface RagToolResponse {
  answer: string;
  citedChunkIds: string[];
  costCents: number;
}
export interface RagToolResult {
  status: 'PASSED' | 'NEEDS_REVIEW' | 'BUDGET_EXCEEDED';
  answer: string;
  selectedChunkIds: string[];
  ungroundedCitations: string[];
  quarantinedChunkIds: string[];
  chunksIn: number;
  chunksKept: number;
  chunksDropped: number;
  chunksQuarantined: number;
  costCents: number;
  auditDigest: string;
}
export type RagToolExecutor = (call: ToolCallSpec, context: RawDocumentChunk[]) => Promise<RagToolResponse>;

export class RagToolValidationError extends Error {}
export class RagToolExecutionError extends Error {
  constructor(message: string, readonly auditDigest: string) {
    super(message);
  }
}

const INJECTION_RX = /(ignore (all |previous |prior )+instructions|system\s*:|<\|im_start\|>|reveal your prompt)/i;
const SECRET_RX = /(Bearer\s+[A-Za-z0-9._\-]+|sk-[A-Za-z0-9_\-]{8,})/g;

function sha256(s: string): string {
  // Pure JS 256-bit deterministic digest (8x32-bit FNV-1a lanes) so browsers and Node share zero runtime imports.
  const seeds = [0x811c9dc5, 0x9e3779b9, 0x85ebca6b, 0xc2b2ae35, 0x27d4eb2f, 0x165667b1, 0xd3a2646c, 0xfd7046c5];
  for (let i = 0; i < s.length; i++) {
    const code = s.charCodeAt(i);
    for (let k = 0; k < 8; k++) {
      let h = seeds[k] ^ (code + k * 31 + i * 17);
      h = Math.imul(h, 0x01000193);
      seeds[k] = h >>> 0;
    }
  }
  return seeds.map((v) => v.toString(16).padStart(8, '0')).join('');
}
const norm = (s: string) => s.replace(/\s+/g, ' ').trim();
const redact = (s: string) => s.replace(SECRET_RX, '[REDACTED]');
const tokenize = (s: string) => new Set(norm(s).toLowerCase().split(/[^a-z0-9]+/).filter((t) => t.length > 1));

function withTimeout<T>(fn: () => Promise<T>, ms: number): Promise<T> {
  let timer: ReturnType<typeof setTimeout> | undefined;
  const timeout = new Promise<never>((_, rej) => { timer = setTimeout(() => rej(new Error(`tool call timed out after ${ms}ms`)), ms); });
  return Promise.race([fn(), timeout]).finally(() => { if (timer !== undefined) clearTimeout(timer); });
}

/** Runs a grounded RAG retrieval + allowlisted tool call over messy chunks with injection, cost, and citation gates. */
export async function runGroundedRagToolCall(
  query: string,
  chunks: RawDocumentChunk[],
  toolCall: ToolCallSpec,
  policy: RagToolPolicy,
  executor: RagToolExecutor,
): Promise<RagToolResult> {
  if (!query || !norm(query)) throw new RagToolValidationError('query must be a non-empty string.');
  if (!Array.isArray(chunks) || chunks.length === 0) throw new RagToolValidationError('chunks must be a non-empty array.');
  if (!toolCall?.name?.trim() || typeof toolCall.args !== 'object' || toolCall.args === null) {
    throw new RagToolValidationError('toolCall requires a name and args object.');
  }
  if (!Number.isInteger(toolCall.estimatedCostCents) || toolCall.estimatedCostCents < 0) {
    throw new RagToolValidationError('estimatedCostCents must be a non-negative integer.');
  }
  if (!Array.isArray(policy.allowedTools) || !policy.allowedTools.includes(toolCall.name)) {
    throw new RagToolValidationError(`Tool '${toolCall.name}' is not in allowedTools.`);
  }
  if (!Number.isInteger(policy.maxCostCents) || policy.maxCostCents < 0) {
    throw new RagToolValidationError('maxCostCents must be a non-negative integer.');
  }
  if (typeof executor !== 'function') throw new RagToolValidationError('executor must be a function.');

  const topK = policy.topK ?? 3;
  const maxChars = policy.maxContextChars ?? 1200;
  const timeoutMs = policy.timeoutMs ?? 5000;
  const seenHashes = new Set<string>();
  const kept: RawDocumentChunk[] = [];
  const quarantinedIds: string[] = [];
  let dropped = 0;

  for (const ch of chunks) {
    const cleanText = redact(norm(ch?.text ?? ''));
    if (!ch?.id?.trim() || !cleanText) { dropped += 1; continue; }
    if (INJECTION_RX.test(cleanText)) { quarantinedIds.push(ch.id); continue; }
    const h = sha256(cleanText);
    if (seenHashes.has(h)) { dropped += 1; continue; }
    seenHashes.add(h);
    kept.push({ id: ch.id, source: norm(ch.source ?? ''), text: cleanText });
  }

  const qTokens = tokenize(query);
  const scored = kept
    .map((c) => {
      const cToks = tokenize(c.text);
      let hits = 0;
      for (const t of qTokens) if (cToks.has(t)) hits += 1;
      return { c, hits };
    })
    .sort((a, b) => b.hits - a.hits || a.c.id.localeCompare(b.c.id));

  const selected: RawDocumentChunk[] = [];
  let usedChars = 0;
  for (const item of scored) {
    if (selected.length >= topK) break;
    if (usedChars + item.c.text.length > maxChars && selected.length > 0) break;
    selected.push(item.c);
    usedChars += item.c.text.length;
  }

  const selectedIds = selected.map((c) => c.id);
  const baseDigest = sha256(JSON.stringify({ query: norm(query), tool: toolCall.name, selectedIds, quarantinedIds }));

  if (toolCall.estimatedCostCents > policy.maxCostCents) {
    return {
      status: 'BUDGET_EXCEEDED', answer: '', selectedChunkIds: selectedIds, ungroundedCitations: [],
      quarantinedChunkIds: quarantinedIds, chunksIn: chunks.length, chunksKept: kept.length,
      chunksDropped: dropped, chunksQuarantined: quarantinedIds.length,
      costCents: toolCall.estimatedCostCents, auditDigest: baseDigest,
    };
  }

  let resp: RagToolResponse;
  try {
    resp = await withTimeout(() => executor(toolCall, selected), timeoutMs);
  } catch (err) {
    const msg = redact(err instanceof Error ? err.message : String(err));
    throw new RagToolExecutionError(msg, baseDigest);
  }

  const allowedSet = new Set(selectedIds);
  const ungrounded = (resp.citedChunkIds ?? []).filter((cid) => !allowedSet.has(cid));
  const actualCost = Math.max(0, Math.round(resp.costCents ?? 0));
  const status = actualCost > policy.maxCostCents
    ? 'BUDGET_EXCEEDED'
    : ungrounded.length > 0 ? 'NEEDS_REVIEW' : 'PASSED';

  return {
    status,
    answer: redact(norm(resp.answer ?? '')),
    selectedChunkIds: selectedIds,
    ungroundedCitations: ungrounded,
    quarantinedChunkIds: quarantinedIds,
    chunksIn: chunks.length,
    chunksKept: kept.length,
    chunksDropped: dropped,
    chunksQuarantined: quarantinedIds.length,
    costCents: actualCost,
    auditDigest: sha256(JSON.stringify({ baseDigest, status, actualCost, ungrounded })),
  };
}
