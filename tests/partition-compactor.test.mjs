import test from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { execFileSync } from 'node:child_process';
import { compactMedallionBatch, processMedallionStream } from '../dist/index.mjs';

const CLI_PATH = path.resolve('bin/zeroq-cli.mjs');

test('Multi-Source Partition Compaction & Schema Contracts', async (t) => {
  await t.test('normal case: deduplicates replays, groups sorted partitions, preserves rowsIn === rowsOut + rowsRejected', () => {
    const batch = [
      { id: 'e2', topic: 'ingest.s3', timestamp: 1732928400000, seq: 2, retryCount: 0, payload: { order_id: 'o2', amount: 40 } },
      { id: 'e1', topic: 'ingest.kafka', timestamp: 1732924800000, seq: 1, retryCount: 0, payload: { order_id: 'o1', amount: 25 } },
      { id: 'e1', topic: 'ingest.kafka', timestamp: 1732924800000, seq: 1, retryCount: 1, payload: { order_id: 'o1', amount: 25 } },
    ];
    const res = compactMedallionBatch(batch, {
      businessKeyField: 'order_id',
      partitionStrategy: 'hourly',
      numericBounds: { amount: { min: 1, max: 500 } },
    });
    assert.equal(res.rowsIn, 3);
    assert.equal(res.rowsOut, 2);
    assert.equal(res.rowsRejected, 1);
    assert.equal(res.duplicatesDropped, 1);
    assert.equal(res.conservationOk, true);
    assert.deepEqual(Object.keys(res.partitions), ['2024-11-30T00:00:00Z', '2024-11-30T01:00:00Z']);

    const secondPass = compactMedallionBatch(batch, { businessKeyField: 'order_id', partitionStrategy: 'hourly' }, res.checkpoint);
    assert.equal(secondPass.rowsOut, 0);
    assert.equal(secondPass.duplicatesDropped, 3);
    assert.equal(secondPass.conservationOk, true);
  });

  await t.test('empty input: returns zeroed conservation counts on [] and throws TypeError on non-array', () => {
    const empty = compactMedallionBatch([], { businessKeyField: 'order_id' });
    assert.equal(empty.rowsIn, 0);
    assert.equal(empty.rowsOut, 0);
    assert.equal(empty.rowsRejected, 0);
    assert.equal(empty.conservationOk, true);
    assert.throws(() => compactMedallionBatch(null, { businessKeyField: 'order_id' }), TypeError);
  });

  await t.test('malformed input: throws on missing businessKeyField and isolates invalid envelopes/bounds to rejected', () => {
    assert.throws(() => compactMedallionBatch([], { businessKeyField: '' }), TypeError);
    const bad = [
      null,
      { id: 'bad-bounds', topic: 'ingest.api', timestamp: 1732924800000, seq: 1, retryCount: 0, payload: { order_id: 'o9', amount: -5 } },
      { id: 'missing-key', topic: 'ingest.api', timestamp: 1732924800000, seq: 2, retryCount: 0, payload: { amount: 10 } },
    ];
    const res = compactMedallionBatch(bad, {
      businessKeyField: 'order_id',
      numericBounds: { amount: { min: 0 } },
    });
    assert.equal(res.rowsIn, 3);
    assert.equal(res.rowsOut, 0);
    assert.equal(res.rowsRejected, 3);
    assert.equal(res.conservationOk, true);
    assert.equal(res.rejected[0].reason, 'malformed_message_envelope');
    assert.equal(res.rejected[1].reason, 'out_of_bounds_amount');
    assert.equal(res.rejected[2].reason, 'missing_business_key_order_id');
  });

  await t.test('boundary value: accepts exact minAllowedTs watermark and rejects minAllowedTs - 1; rejects negative maxLateMs', () => {
    assert.throws(() => compactMedallionBatch([], { businessKeyField: 'id', maxLateMs: -1 }), RangeError);
    const msgs = [
      { id: 'on-edge', topic: 'ingest.events', timestamp: 10000, seq: 1, retryCount: 0, payload: { id: 'a' } },
      { id: 'one-ms-late', topic: 'ingest.events', timestamp: 9999, seq: 2, retryCount: 0, payload: { id: 'b' } },
    ];
    const res = compactMedallionBatch(msgs, { businessKeyField: 'id', watermarkMs: 15000, maxLateMs: 5000 });
    assert.equal(res.rowsIn, 2);
    assert.equal(res.rowsOut, 1);
    assert.equal(res.watermarkRejected, 1);
    assert.equal(res.rejected[0].message_id, 'one-ms-late');
    assert.equal(res.rejected[0].reason, 'stale_watermark');
  });

  await t.test('CLI dependency/input failure: rejects missing file, missing --key, and bad JSON cleanly', () => {
    assert.throws(() => execFileSync('node', [CLI_PATH, 'compact', '/nonexistent/path.json', '--key', 'id'], { encoding: 'utf8', stdio: 'pipe' }), /file not found/);
    const tmp = fs.mkdtempSync(path.join(os.tmpdir(), 'zeroq-compact-'));
    try {
      const f = path.join(tmp, 'events.json');
      fs.writeFileSync(f, JSON.stringify([{ id: 'c1', topic: 't1', timestamp: 1732924800000, seq: 1, retryCount: 0, payload: { k: 'v1' } }]));
      assert.throws(() => execFileSync('node', [CLI_PATH, 'compact', f], { encoding: 'utf8', stdio: 'pipe' }), /requires --key/);
      const out = JSON.parse(execFileSync('node', [CLI_PATH, 'compact', f, '--key', 'k', '--partition', 'daily'], { encoding: 'utf8' }));
      assert.equal(out.rowsIn, 1);
      assert.equal(out.rowsOut, 1);
      assert.equal(out.conservationOk, true);
    } finally {
      fs.rmSync(tmp, { recursive: true, force: true });
    }
  });

  await t.test('invariant and 1000-row benchmark: enforces rowsIn === rowsOut + rowsRejected and eliminates duplicate leakage', () => {
    const batch = [];
    for (let i = 0; i < 800; i++) {
      batch.push({ id: `u_${i}`, topic: 'events.clean', timestamp: 1732924800000 + i * 1000, seq: i, retryCount: 0, payload: { row_id: `r_${i}`, val: i } });
    }
    for (let i = 0; i < 150; i++) {
      batch.push({ id: `u_${i}`, topic: 'events.dup', timestamp: 1732924800000 + i * 1000, seq: i, retryCount: 1, payload: { row_id: `r_${i}`, val: i } });
    }
    for (let i = 0; i < 50; i++) {
      batch.push({ id: `bad_${i}`, topic: 'events.bad', timestamp: 1732924800000, seq: i, retryCount: 0, payload: { val: -1 } });
    }
    const before = processMedallionStream(batch, { businessKeyField: 'row_id' });
    const after = compactMedallionBatch(batch, { businessKeyField: 'row_id', numericBounds: { val: { min: 0 } } });
    assert.equal(before.silver_records.length, 950);
    assert.equal(after.rowsIn, 1000);
    assert.equal(after.rowsOut, 800);
    assert.equal(after.duplicatesDropped, 150);
    assert.equal(after.schemaQuarantined, 50);
    assert.equal(after.rowsRejected, 200);
    assert.equal(after.conservationOk, true);
  });
});
