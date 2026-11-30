import test from 'node:test';
import assert from 'node:assert/strict';
import { processMedallionStream } from '../dist/index.mjs';

test('Lakehouse Medallion Streaming & SCD Type 2 Engine', async (t) => {
  await t.test('processes streaming events into Bronze audit, Silver cleansed, and Gold SCD2 timelines', () => {
    const stream = [
      { id: 'msg_001', topic: 'crm.customer', timestamp: 1732924800000, seq: 1, retryCount: 0, payload: { customer_id: 'cust_101', tier: 'Standard', updated_at: '2026-11-30T00:00:00Z' } },
      { id: 'msg_002', topic: 'crm.customer', timestamp: 1732928400000, seq: 2, retryCount: 0, payload: { customer_id: 'cust_101', tier: 'Enterprise', updated_at: '2026-11-30T01:00:00Z' } },
    ];
    const res = processMedallionStream(stream, { businessKeyField: 'customer_id', timestampField: 'updated_at', partitionStrategy: 'daily' });
    assert.equal(res.bronze_count, 2);
    assert.equal(res.silver_records.length, 2);
    assert.equal(res.quarantine_records.length, 0);
    assert.equal(res.silver_records[0]._business_key, 'cust_101');
    assert.equal(res.silver_records[0]._partition_key, '2024-11-30');
    assert.equal(res.gold_scd2_records.length, 2);
    const v1 = res.gold_scd2_records.find((d) => d._version === 1);
    const v2 = res.gold_scd2_records.find((d) => d._version === 2);
    assert.ok(v1 && v2);
    assert.equal(v1._is_current, false);
    assert.equal(v1._effective_to, '2026-11-30T01:00:00.000Z');
    assert.equal(v1.data.tier, 'Standard');
    assert.equal(v2._is_current, true);
    assert.equal(v2._effective_to, null);
    assert.equal(v2.data.tier, 'Enterprise');
  });

  await t.test('handles empty message streams safely returning zero counts without errors', () => {
    const res = processMedallionStream([], { businessKeyField: 'account_id' });
    assert.equal(res.bronze_count, 0);
    assert.deepEqual(res.silver_records, []);
    assert.deepEqual(res.gold_scd2_records, []);
    assert.deepEqual(res.quarantine_records, []);
  });

  await t.test('quarantines records missing required business key or invalid payload without crashing stream', () => {
    const stream = [
      { id: 'msg_bad_01', topic: 'crm.orders', timestamp: Date.now(), seq: 1, retryCount: 0, payload: 'bad_payload' },
      { id: 'msg_bad_02', topic: 'crm.orders', timestamp: Date.now(), seq: 2, retryCount: 0, payload: { amount: 150 } },
      { id: 'msg_good_01', topic: 'crm.orders', timestamp: Date.now(), seq: 3, retryCount: 0, payload: { order_id: 'ord_99', amount: 350 } },
    ];
    const res = processMedallionStream(stream, { businessKeyField: 'order_id' });
    assert.equal(res.bronze_count, 3);
    assert.equal(res.silver_records.length, 1);
    assert.equal(res.quarantine_records.length, 2);
    assert.equal(res.quarantine_records[0].reason, 'invalid_payload_object');
    assert.equal(res.quarantine_records[1].reason, 'missing_business_key_order_id');
    assert.equal(res.silver_records[0]._business_key, 'ord_99');
  });

  await t.test('avoids duplicate SCD2 version creation when entity payload is identical (idempotent delta)', () => {
    const stream = [
      { id: 'msg_rep_01', topic: 'dim_store', timestamp: 1732924800000, seq: 1, retryCount: 0, payload: { store_id: 's5', status: 'ACTIVE' } },
      { id: 'msg_rep_02', topic: 'dim_store', timestamp: 1732928400000, seq: 2, retryCount: 0, payload: { store_id: 's5', status: 'ACTIVE' } },
    ];
    const res = processMedallionStream(stream, { businessKeyField: 'store_id' });
    assert.equal(res.silver_records.length, 2);
    assert.equal(res.gold_scd2_records.length, 1);
    assert.equal(res.gold_scd2_records[0]._version, 1);
    assert.equal(res.gold_scd2_records[0]._is_current, true);
  });

  await t.test('throws descriptive TypeError when stream options lack businessKeyField', () => {
    assert.throws(() => processMedallionStream([], {}), { name: 'TypeError', message: 'MedallionStreamOptions requires a valid string businessKeyField' });
    assert.throws(() => processMedallionStream('invalid', { businessKeyField: 'id' }), { name: 'TypeError', message: 'messages parameter must be an array of Message objects' });
  });

  await t.test('quarantines records failing strict required schema fields validation with accurate reason codes', () => {
    const stream = [{ id: 'msg_req_fail', topic: 'finance.invoices', timestamp: Date.now(), seq: 1, retryCount: 0, payload: { invoice_id: 'inv_100', tax_rate: null } }];
    const res = processMedallionStream(stream, { businessKeyField: 'invoice_id', requiredFields: ['invoice_id', 'tax_rate', 'total_amount'] });
    assert.equal(res.silver_records.length, 0);
    assert.equal(res.quarantine_records.length, 1);
    assert.equal(res.quarantine_records[0].reason, 'missing_required_field_tax_rate');
  });

  await t.test('guarantees single is_current active record, monotonic versions, and deterministic surrogate keys', () => {
    const stream = [
      { id: 'msg_inv_1', topic: 'telemetry', timestamp: 1732924800000, seq: 1, retryCount: 0, payload: { dev_id: 'dev_A', fw: '1.0', updated_at: '2026-11-30T00:00:00Z' } },
      { id: 'msg_inv_2', topic: 'telemetry', timestamp: 1732928400000, seq: 2, retryCount: 0, payload: { dev_id: 'dev_A', fw: '1.1', updated_at: '2026-11-30T01:00:00Z' } },
      { id: 'msg_inv_3', topic: 'telemetry', timestamp: 1732932000000, seq: 3, retryCount: 0, payload: { dev_id: 'dev_A', fw: '1.2', updated_at: '2026-11-30T02:00:00Z' } },
    ];
    const r1 = processMedallionStream(stream, { businessKeyField: 'dev_id', timestampField: 'updated_at' });
    const r2 = processMedallionStream(stream, { businessKeyField: 'dev_id', timestampField: 'updated_at' });
    const active = r1.gold_scd2_records.filter((d) => d._is_current);
    assert.equal(active.length, 1);
    assert.equal(active[0]._version, 3);
    assert.deepEqual(r1.gold_scd2_records.map((d) => d._version), [1, 2, 3]);
    assert.deepEqual(r1.gold_scd2_records.map((d) => d._surrogate_key), r2.gold_scd2_records.map((d) => d._surrogate_key));
  });
});
