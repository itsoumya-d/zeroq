import test from 'node:test';
import assert from 'node:assert/strict';
import http from 'node:http';
import { execFile } from 'node:child_process';
import { promisify } from 'node:util';
import { fileURLToPath } from 'node:url';

const execFileAsync = promisify(execFile);

const ADAPTER_URL = new URL('../integrations/certiflow-ai/adapter.mjs', import.meta.url);
const EXAMPLE_PATH = fileURLToPath(new URL('../integrations/certiflow-ai/example.mjs', import.meta.url));
const FIXTURE_PATH = fileURLToPath(new URL('../integrations/certiflow-ai/fixtures/events.json', import.meta.url));

function startCertiFlowMock(mode = 'ok') {
  return new Promise((resolve) => {
    const server = http.createServer((req, res) => {
      if (req.method !== 'POST' || req.url !== '/api/verify') {
        res.writeHead(404, { 'content-type': 'application/json' });
        res.end(JSON.stringify({ error: 'Not found' }));
        return;
      }
      let raw = '';
      req.on('data', (c) => { raw += c; });
      req.on('end', () => {
        if (mode === 'slow') {
          setTimeout(() => {
            res.writeHead(200, { 'content-type': 'application/json' });
            res.end(JSON.stringify({ status: 'pass' }));
          }, 250);
          return;
        }
        if (mode === 'http500') {
          res.writeHead(500, { 'content-type': 'application/json' });
          res.end(JSON.stringify({ error: 'Internal server error' }));
          return;
        }
        if (mode === 'bad_json') {
          res.writeHead(200, { 'content-type': 'text/plain' });
          res.end('NOT-JSON');
          return;
        }
        let body = {};
        try { body = JSON.parse(raw || '{}'); } catch { body = {}; }
        if (!body.controlId || !body.controlName) {
          res.writeHead(400, { 'content-type': 'application/json' });
          res.end(JSON.stringify({ error: 'Control ID and name are required' }));
          return;
        }
        res.writeHead(200, { 'content-type': 'application/json' });
        res.end(JSON.stringify({
          controlId: body.controlId,
          controlName: body.controlName,
          verificationMethod: 'demo',
          status: mode === 'fail_status' ? 'fail' : 'pass',
          timestamp: new Date().toISOString(),
        }));
      });
    });
    server.listen(0, '127.0.0.1', () => {
      const addr = server.address();
      resolve({ url: `http://127.0.0.1:${addr.port}`, close: () => new Promise((r) => server.close(r)) });
    });
  });
}

test('ZeroQ + CertiFlow AI integration', async (t) => {
  await t.test('normal case: compacts fixture and verifies compliance via CertiFlow /api/verify', async () => {
    const { compactFileAndVerifyCompliance } = await import(ADAPTER_URL.href);
    const srv = await startCertiFlowMock('ok');
    try {
      const res = await compactFileAndVerifyCompliance(FIXTURE_PATH, {
        businessKeyField: 'trade_id',
        partitionStrategy: 'daily',
        certiflowUrl: srv.url,
      });
      assert.equal(res.compaction.rowsIn, 6);
      assert.equal(res.compaction.rowsOut, 4);
      assert.equal(res.compaction.rowsRejected, 2);
      assert.equal(res.compaction.duplicatesDropped, 1);
      assert.equal(res.compaction.conservationOk, true);
      assert.equal(res.verification.status, 'pass');
      assert.equal(res.verification.controlId, 'CC7.2');

      const { stdout: out } = await execFileAsync('node', [EXAMPLE_PATH, '--fixture', FIXTURE_PATH], {
        env: { ...process.env, CERTIFLOW_AI_URL: srv.url },
        encoding: 'utf8',
      });
      const parsed = JSON.parse(out);
      assert.equal(parsed.compaction.rowsIn, 6);
      assert.equal(parsed.verification.status, 'pass');
    } finally {
      await srv.close();
    }
  });

  await t.test('empty input: rejects empty event array before calling CertiFlow AI', async () => {
    const { compactAndVerifyCompliance } = await import(ADAPTER_URL.href);
    await assert.rejects(
      compactAndVerifyCompliance([], { businessKeyField: 'trade_id', certiflowUrl: 'http://127.0.0.1:9' }),
      /non-empty array/i,
    );
  });

  await t.test('malformed input: rejects non-array events, blank key, and missing URL', async () => {
    const { compactAndVerifyCompliance, CertiFlowAdapterError } = await import(ADAPTER_URL.href);
    await assert.rejects(
      compactAndVerifyCompliance({ bad: true }, { businessKeyField: 'trade_id', certiflowUrl: 'http://127.0.0.1:9' }),
      TypeError,
    );
    await assert.rejects(
      compactAndVerifyCompliance([{ id: '1', topic: 't', timestamp: 1732924800000, seq: 1, retryCount: 0, payload: { trade_id: 'a' } }], { businessKeyField: '  ', certiflowUrl: 'http://127.0.0.1:9' }),
      /businessKeyField/,
    );
    await assert.rejects(
      compactAndVerifyCompliance([{ id: '1', topic: 't', timestamp: 1732924800000, seq: 1, retryCount: 0, payload: { trade_id: 'a' } }], { businessKeyField: 'trade_id', certiflowUrl: '' }),
      CertiFlowAdapterError,
    );
  });

  await t.test('boundary case: single valid event passes and short timeout triggers error cleanly', async () => {
    const { compactAndVerifyCompliance, CertiFlowAdapterError } = await import(ADAPTER_URL.href);
    const okSrv = await startCertiFlowMock('ok');
    const slowSrv = await startCertiFlowMock('slow');
    try {
      const one = [{ id: 'e1', topic: 't', timestamp: 1732924800000, seq: 1, retryCount: 0, payload: { trade_id: 't1', amount_minor: 1 } }];
      const res = await compactAndVerifyCompliance(one, { businessKeyField: 'trade_id', certiflowUrl: okSrv.url });
      assert.equal(res.compaction.rowsIn, 1);
      assert.equal(res.compaction.rowsOut, 1);
      assert.equal(res.compaction.rowsRejected, 0);

      await assert.rejects(
        compactAndVerifyCompliance(one, { businessKeyField: 'trade_id', certiflowUrl: slowSrv.url, timeoutMs: 40 }),
        CertiFlowAdapterError,
      );
    } finally {
      await okSrv.close();
      await slowSrv.close();
    }
  });

  await t.test('dependency failure: HTTP 500, malformed JSON, and fail status raise CertiFlowAdapterError', async () => {
    const { compactAndVerifyCompliance, CertiFlowAdapterError } = await import(ADAPTER_URL.href);
    const ev = [{ id: 'e1', topic: 't', timestamp: 1732924800000, seq: 1, retryCount: 0, payload: { trade_id: 't1' } }];
    for (const mode of ['http500', 'bad_json', 'fail_status']) {
      const srv = await startCertiFlowMock(mode);
      try {
        await assert.rejects(
          compactAndVerifyCompliance(ev, { businessKeyField: 'trade_id', certiflowUrl: srv.url }),
          CertiFlowAdapterError,
        );
      } finally {
        await srv.close();
      }
    }
  });

  await t.test('property invariant: rowsIn === rowsOut + rowsRejected and replay determinism across 100 events', async () => {
    const { compactAndVerifyCompliance } = await import(ADAPTER_URL.href);
    const srv = await startCertiFlowMock('ok');
    try {
      const events = [];
      for (let i = 0; i < 100; i += 1) {
        events.push({
          id: i % 5 === 0 ? `evt-${i - 1}` : `evt-${i}`,
          topic: 'ingest.trades',
          timestamp: 1732924800000 + (i * 1000),
          seq: i + 1,
          retryCount: 0,
          payload: i % 7 === 0 ? { amount_minor: i } : { trade_id: `tr-${i}`, amount_minor: i + 10 },
        });
      }
      const r1 = await compactAndVerifyCompliance(events, { businessKeyField: 'trade_id', certiflowUrl: srv.url });
      const r2 = await compactAndVerifyCompliance(events, { businessKeyField: 'trade_id', certiflowUrl: srv.url });
      assert.equal(r1.compaction.rowsIn, r1.compaction.rowsOut + r1.compaction.rowsRejected);
      assert.equal(r1.compaction.rowsIn, 100);
      assert.equal(r1.compaction.conservationOk, true);
      assert.equal(r1.compaction.rowsOut, r2.compaction.rowsOut);
      assert.equal(r1.verification.status, 'pass');
    } finally {
      await srv.close();
    }
  });
});
