import test from 'node:test';
import assert from 'node:assert/strict';
import http from 'node:http';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import {
  AeoGeoAdapterError,
  buildAuditPayload,
  compactAndSubmitAudit,
  compactFileAndSubmitAudit,
} from '../integrations/aeo_geo/adapter.mjs';

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const FIXTURE = path.join(__dirname, '..', 'integrations', 'aeo_geo', 'fixtures', 'events.json');

async function withStubServer(handler, fn) {
  const server = http.createServer(handler);
  await new Promise((resolve) => server.listen(0, '127.0.0.1', resolve));
  const { port } = server.address();
  try {
    return await fn(`http://127.0.0.1:${port}`);
  } finally {
    server.close();
  }
}

test('compacts fixture and posts governance payload to /api/free-audit (normal case)', async () => {
  let received = null;
  await withStubServer((req, res) => {
    let raw = '';
    req.on('data', (c) => { raw += c; });
    req.on('end', () => {
      received = JSON.parse(raw);
      res.writeHead(200, { 'content-type': 'application/json' });
      res.end(JSON.stringify({ ok: true, id: 'audit-42', domainUrl: received.domainUrl }));
    });
  }, async (baseUrl) => {
    const res = await compactFileAndSubmitAudit(FIXTURE, {
      businessKeyField: 'clip_id',
      websiteUrl: 'https://www.example.org/events',
      aeoGeoUrl: baseUrl,
    });
    assert.equal(res.compaction.rowsIn, 4);
    assert.equal(res.compaction.duplicatesDropped, 1);
    assert.equal(res.compaction.rowsRejected, 2);
    assert.equal(res.compaction.rowsOut, 2);
    assert.equal(res.compaction.rowsOut + res.compaction.rowsRejected, res.compaction.rowsIn);
    assert.equal(res.compaction.conservationOk, true);
    assert.equal(received.domainUrl, 'example.org');
    assert.equal(res.audit.id, 'audit-42');
  });
});

test('rejects empty events array and missing businessKeyField (empty input)', async () => {
  await assert.rejects(
    () => compactAndSubmitAudit([], { businessKeyField: 'clip_id', websiteUrl: 'https://example.org', aeoGeoUrl: 'http://127.0.0.1:9' }),
    (err) => err instanceof AeoGeoAdapterError && /non-empty/.test(err.message),
  );
  await assert.rejects(
    () => compactAndSubmitAudit([{ id: '1', topic: 't', timestamp: 1, seq: 1, payload: {} }], { businessKeyField: ' ', websiteUrl: 'https://example.org', aeoGeoUrl: 'http://127.0.0.1:9' }),
    (err) => err instanceof AeoGeoAdapterError && /businessKeyField/.test(err.message),
  );
});

test('rejects invalid websiteUrl and non-array events (malformed input)', async () => {
  assert.throws(
    () => buildAuditPayload({ rowsIn: 1, rowsOut: 1, rowsRejected: 0, duplicatesDropped: 0, conservationOk: true, partitions: {} }, { websiteUrl: 'http://' }),
    AeoGeoAdapterError,
  );
  await assert.rejects(
    () => compactAndSubmitAudit('not-an-array', { businessKeyField: 'clip_id', websiteUrl: 'https://example.org', aeoGeoUrl: 'http://127.0.0.1:9' }),
    TypeError,
  );
});

test('collapses duplicate-only batch cleanly while preserving conservation (boundary value)', async () => {
  const dup = [
    { id: 'd1', topic: 'ingest.clips', timestamp: 1732924800000, seq: 1, retryCount: 0, payload: { clip_id: 'c-1' } },
    { id: 'd1', topic: 'ingest.clips', timestamp: 1732924800000, seq: 1, retryCount: 1, payload: { clip_id: 'c-1' } },
  ];
  await withStubServer((_req, res) => {
    res.writeHead(200, { 'content-type': 'application/json' });
    res.end(JSON.stringify({ ok: true }));
  }, async (baseUrl) => {
    const res = await compactAndSubmitAudit(dup, {
      businessKeyField: 'clip_id',
      websiteUrl: 'example.org',
      aeoGeoUrl: baseUrl,
    });
    assert.equal(res.compaction.rowsOut, 1);
    assert.equal(res.compaction.duplicatesDropped, 1);
    assert.equal(res.compaction.rowsRejected, 1);
    assert.equal(res.compaction.rowsOut + res.compaction.rowsRejected, res.compaction.rowsIn);
  });
});

test('surfaces HTTP 500, non-JSON responses, and missing fixture cleanly (dependency failure)', async () => {
  await assert.rejects(
    () => compactFileAndSubmitAudit('/nonexistent/missing.json', { businessKeyField: 'clip_id', websiteUrl: 'https://example.org', aeoGeoUrl: 'http://127.0.0.1:9' }),
    (err) => err instanceof AeoGeoAdapterError && /not found/i.test(err.message),
  );
  await withStubServer((_req, res) => {
    res.writeHead(500, { 'content-type': 'application/json' });
    res.end(JSON.stringify({ error: 'audit store down' }));
  }, async (baseUrl) => {
    await assert.rejects(
      () => compactFileAndSubmitAudit(FIXTURE, { businessKeyField: 'clip_id', websiteUrl: 'https://example.org', aeoGeoUrl: baseUrl }),
      (err) => err instanceof AeoGeoAdapterError && /HTTP 500/.test(err.message),
    );
  });
  await withStubServer((_req, res) => {
    res.writeHead(200, { 'content-type': 'text/plain' });
    res.end('not json');
  }, async (baseUrl) => {
    await assert.rejects(
      () => compactFileAndSubmitAudit(FIXTURE, { businessKeyField: 'clip_id', websiteUrl: 'https://example.org', aeoGeoUrl: baseUrl }),
      (err) => err instanceof AeoGeoAdapterError && /non-JSON/.test(err.message),
    );
  });
});
