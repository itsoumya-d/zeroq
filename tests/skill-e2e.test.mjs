import { describe, test } from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { execFileSync } from 'node:child_process';

const ROOT = path.resolve(import.meta.dirname, '..');
const CLI = path.join(ROOT, 'bin', 'zeroq-cli.mjs');

function runCli(args) {
  try {
    const stdout = execFileSync(process.execPath, [CLI, ...args], {
      cwd: ROOT,
      encoding: 'utf8',
    });
    return { code: 0, stdout, stderr: '' };
  } catch (err) {
    return {
      code: typeof err.status === 'number' ? err.status : 1,
      stdout: err.stdout ? String(err.stdout) : '',
      stderr: err.stderr ? String(err.stderr) : '',
    };
  }
}

function withTempFixture(payload, fn) {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'zeroq-skill-'));
  const file = path.join(dir, 'events.json');
  fs.writeFileSync(file, typeof payload === 'string' ? payload : JSON.stringify(payload, null, 2), 'utf8');
  try {
    fn(file, dir);
  } finally {
    fs.rmSync(dir, { recursive: true, force: true });
  }
}

describe('zeroq agent skill CLI e2e', () => {
  test('normal flow validates valid fixture and runs medallion pipeline', () => {
    const validEvents = [
      { id: 'e1', topic: 'orders.created', timestamp: 1700000000000, seq: 1, retryCount: 0, ttl: 60000, payload: { order_id: 'o-1', status: 'new' } },
      { id: 'e2', topic: 'orders.created', timestamp: 1700000005000, seq: 2, retryCount: 0, ttl: 60000, payload: { order_id: 'o-1', status: 'paid' } },
    ];
    withTempFixture(validEvents, (file) => {
      const v = runCli(['verify', file]);
      assert.equal(v.code, 0);
      const vp = JSON.parse(v.stdout);
      assert.equal(vp.total, 2);
      assert.equal(vp.passed, 2);

      const m = runCli(['medallion', file, '--key', 'order_id', '--partition', 'daily']);
      assert.equal(m.code, 0);
      const mp = JSON.parse(m.stdout);
      assert.equal(mp.bronze_count, 2);
      assert.equal(mp.silver_count, 2);
      assert.equal(mp.gold_scd2_count, 2);
      assert.equal(mp.quarantine_count, 0);
    });
  });

  test('empty array fixture rejected clearly without crash', () => {
    withTempFixture([], (file) => {
      const res = runCli(['verify', file]);
      assert.notEqual(res.code, 0);
      assert.match(res.stderr, /non-empty array/i);
    });
  });

  test('malformed JSON, missing file, and missing medallion key exit cleanly with errors', () => {
    const missing = runCli(['verify', '/tmp/does-not-exist-zeroq-fixture.json']);
    assert.notEqual(missing.code, 0);
    assert.match(missing.stderr, /file not found/i);

    withTempFixture('{not-valid-json', (file) => {
      const badJson = runCli(['verify', file]);
      assert.notEqual(badJson.code, 0);
      assert.match(badJson.stderr, /invalid JSON/i);
    });

    withTempFixture([{ id: '1', topic: 'a.b', timestamp: 1, seq: 0, retryCount: 0, ttl: 1000, payload: { k: 'v' } }], (file) => {
      const noKey = runCli(['medallion', file]);
      assert.notEqual(noKey.code, 0);
      assert.match(noKey.stderr, /requires --key/i);
    });
  });

  test('approval boundary: repair --write refuses without --yes, then repairs with --yes', () => {
    const brokenMechanical = [
      { topic: 'telemetry.events', payload: { user_id: 'u-1' }, ttl: -5, retryCount: -1 },
    ];
    withTempFixture(brokenMechanical, (file) => {
      const beforeBytes = fs.readFileSync(file, 'utf8');
      const blocked = runCli(['repair', file, '--write']);
      assert.equal(blocked.code, 2);
      assert.match(blocked.stderr, /--yes/i);
      assert.equal(fs.readFileSync(file, 'utf8'), beforeBytes, 'must not modify file without --yes');

      const dry = runCli(['repair', file, '--dry-run']);
      assert.equal(dry.code, 0);
      assert.equal(JSON.parse(dry.stdout).wrote, false);
      assert.equal(fs.readFileSync(file, 'utf8'), beforeBytes, 'dry-run must not modify file');

      const applied = runCli(['repair', file, '--write', '--yes']);
      assert.equal(applied.code, 0);
      const ap = JSON.parse(applied.stdout);
      assert.equal(ap.wrote, true);
      assert.equal(ap.passedCount, 1);

      const postVerify = runCli(['verify', file]);
      assert.equal(postVerify.code, 0);
    });
  });

  test('non-mechanical invalid topic remains unresolved and exits 1', () => {
    const badTopic = [{ id: 'x1', topic: 'bad topic with spaces', timestamp: 1700000000000, payload: { a: 1 }, ttl: 1000, retryCount: 0, seq: 1 }];
    withTempFixture(badTopic, (file) => {
      const res = runCli(['repair', file, '--dry-run']);
      assert.equal(res.code, 1);
      const parsed = JSON.parse(res.stdout);
      assert.equal(parsed.passedCount, 0);
      assert.ok(parsed.results[0].unresolved.some((u) => u.check_id === 'topic_format'));
    });
  });

  test('skill and README expose executable steps and install prompt', () => {
    const skill = fs.readFileSync(path.join(ROOT, 'skills', 'zeroq', 'SKILL.md'), 'utf8');
    const readme = fs.readFileSync(path.join(ROOT, 'README.md'), 'utf8');
    assert.ok(skill.includes('npm ci && npm run build'));
    assert.ok(skill.includes('node bin/zeroq-cli.mjs verify'));
    assert.ok(skill.includes('node bin/zeroq-cli.mjs repair'));
    assert.ok(skill.includes('node bin/zeroq-cli.mjs medallion'));
    assert.ok(readme.includes('## Use it from an agent'));
  });
});
