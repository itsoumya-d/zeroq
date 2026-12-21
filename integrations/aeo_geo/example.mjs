import http from 'node:http';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { compactFileAndSubmitAudit } from './adapter.mjs';

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const fixturePath = path.join(__dirname, 'fixtures', 'events.json');

// Local stub implementing aeo_geo's public POST /api/free-audit contract.
const server = http.createServer((req, res) => {
  if (req.method !== 'POST' || req.url !== '/api/free-audit') {
    res.writeHead(404, { 'content-type': 'application/json' });
    res.end(JSON.stringify({ error: 'Not found' }));
    return;
  }
  let raw = '';
  req.on('data', (chunk) => {
    raw += chunk;
  });
  req.on('end', () => {
    const body = JSON.parse(raw);
    res.writeHead(200, { 'content-type': 'application/json' });
    res.end(JSON.stringify({ ok: true, id: 'audit-local-001', domainUrl: body.domainUrl }));
  });
});

await new Promise((resolve) => server.listen(0, '127.0.0.1', resolve));
const { port } = server.address();
try {
  const result = await compactFileAndSubmitAudit(fixturePath, {
    businessKeyField: 'clip_id',
    websiteUrl: 'https://www.example.org',
    aeoGeoUrl: `http://127.0.0.1:${port}`,
  });
  console.log(JSON.stringify({
    rowsIn: result.compaction.rowsIn,
    rowsOut: result.compaction.rowsOut,
    rowsRejected: result.compaction.rowsRejected,
    duplicatesDropped: result.compaction.duplicatesDropped,
    conservationOk: result.compaction.conservationOk,
    audit: result.audit,
  }, null, 2));
} finally {
  server.close();
}
