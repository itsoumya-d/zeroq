#!/usr/bin/env node
// Thin CLI wrapper exposing ZeroQ verify/repair and Medallion pipelines to agent skills.

import fs from 'node:fs';
import path from 'node:path';
import { verifyEnvelope, repairEnvelope, processMedallionStream, compactMedallionBatch, auditDeploymentBundle, verifyControlledRelease } from '../dist/index.mjs';

function fail(message, code = 1) {
  process.stderr.write(`Error: ${message}\n`);
  process.exit(code);
}

function parseArgs(argv) {
  const [, , cmd, target, ...rest] = argv;
  const flags = { dryRun: false, write: false, yes: false, key: '', partition: 'daily', maxLateMs: undefined, watermarkMs: undefined };
  for (let i = 0; i < rest.length; i++) {
    const a = rest[i];
    if (a === '--dry-run') flags.dryRun = true;
    else if (a === '--write') flags.write = true;
    else if (a === '--yes') flags.yes = true;
    else if (a === '--key') flags.key = rest[++i] || '';
    else if (a === '--partition') flags.partition = rest[++i] || '';
    else if (a === '--max-late-ms') flags.maxLateMs = Number(rest[++i]);
    else if (a === '--watermark-ms') flags.watermarkMs = Number(rest[++i]);
    else fail(`unknown option '${a}'`);
  }
  return { cmd, target, flags };
}

function readEventsFile(filePath) {
  if (!filePath) fail('missing fixture JSON file path');
  const resolved = path.resolve(filePath);
  if (!fs.existsSync(resolved)) fail(`file not found: ${filePath}`);
  let data;
  try {
    data = JSON.parse(fs.readFileSync(resolved, 'utf8'));
  } catch (err) {
    fail(`invalid JSON in ${filePath}: ${err instanceof Error ? err.message : String(err)}`);
  }
  if (!Array.isArray(data) || data.length === 0) {
    fail('input JSON must be a non-empty array of message envelopes');
  }
  if (data.some((item) => !item || typeof item !== 'object' || Array.isArray(item))) {
    fail('every element in the envelope array must be a JSON object');
  }
  return { resolved, data };
}

function cmdVerify(filePath) {
  const { data } = readEventsFile(filePath);
  const results = data.map((msg, index) => ({ index, ...verifyEnvelope(msg) }));
  const passed = results.filter((r) => r.passed).length;
  const failed = results.length - passed;
  const minScore = Math.min(...results.map((r) => r.score));
  const out = { total: results.length, passed, failed, minScore, results };
  process.stdout.write(JSON.stringify(out, null, 2) + '\n');
  process.exit(failed === 0 ? 0 : 1);
}

function cmdRepair(filePath, flags) {
  const { resolved, data } = readEventsFile(filePath);
  if (flags.write && !flags.yes) {
    fail('file write blocked: inspect --dry-run first and re-run with --write --yes after user approval', 2);
  }
  const shouldWrite = flags.write && flags.yes && !flags.dryRun;
  const outcomes = data.map((msg, index) => ({ index, ...repairEnvelope(msg) }));
  const repairedMsgs = outcomes.map((o) => o.message);
  if (shouldWrite) {
    fs.writeFileSync(resolved, JSON.stringify(repairedMsgs, null, 2) + '\n', 'utf8');
  }
  const passedCount = outcomes.filter((o) => o.passed).length;
  const repairedCount = outcomes.filter((o) => o.rounds_log.some((l) => l.repairs && l.repairs.length > 0)).length;
  const out = {
    dryRun: !shouldWrite,
    wrote: shouldWrite,
    total: outcomes.length,
    repairedCount,
    passedCount,
    results: outcomes.map(({ index, initial_score, final_score, passed, rounds_log, unresolved }) => ({
      index,
      initial_score,
      final_score,
      passed,
      rounds_log,
      unresolved,
    })),
  };
  process.stdout.write(JSON.stringify(out, null, 2) + '\n');
  process.exit(passedCount === outcomes.length ? 0 : 1);
}

function cmdMedallion(filePath, flags) {
  if (!flags.key || !flags.key.trim()) fail('medallion requires --key <businessKeyField>');
  if (flags.partition !== 'daily' && flags.partition !== 'hourly') {
    fail(`unsupported partition strategy '${flags.partition}' (use 'daily' or 'hourly')`);
  }
  const { data } = readEventsFile(filePath);
  const result = processMedallionStream(data, {
    businessKeyField: flags.key.trim(),
    partitionStrategy: flags.partition,
  });
  const out = {
    bronze_count: result.bronze_count,
    silver_count: result.silver_records.length,
    gold_scd2_count: result.gold_scd2_records.length,
    quarantine_count: result.quarantine_records.length,
    result,
  };
  process.stdout.write(JSON.stringify(out, null, 2) + '\n');
}

function cmdCompact(filePath, flags) {
  if (!flags.key || !flags.key.trim()) fail('compact requires --key <businessKeyField>');
  if (flags.partition !== 'daily' && flags.partition !== 'hourly') {
    fail(`unsupported partition strategy '${flags.partition}' (use 'daily' or 'hourly')`);
  }
  const { data } = readEventsFile(filePath);
  const res = compactMedallionBatch(data, {
    businessKeyField: flags.key.trim(),
    partitionStrategy: flags.partition,
    ...(flags.maxLateMs !== undefined ? { maxLateMs: flags.maxLateMs } : {}),
    ...(flags.watermarkMs !== undefined ? { watermarkMs: flags.watermarkMs } : {}),
  });
  const out = {
    rowsIn: res.rowsIn,
    rowsOut: res.rowsOut,
    rowsRejected: res.rowsRejected,
    duplicatesDropped: res.duplicatesDropped,
    watermarkRejected: res.watermarkRejected,
    schemaQuarantined: res.schemaQuarantined,
    conservationOk: res.conservationOk,
    elapsedMs: res.elapsedMs,
    partitionKeys: Object.keys(res.partitions),
    partitions: res.partitions,
    rejected: res.rejected,
  };
  process.stdout.write(JSON.stringify(out, null, 2) + '\n');
}

function cmdPreflight(filePath) {
  if (!filePath) fail('missing deployment bundle JSON file path');
  const resolved = path.resolve(filePath);
  if (!fs.existsSync(resolved)) fail(`file not found: ${filePath}`);
  let bundle;
  try {
    bundle = JSON.parse(fs.readFileSync(resolved, 'utf8'));
  } catch (err) {
    fail(`invalid JSON in ${filePath}: ${err instanceof Error ? err.message : String(err)}`);
  }
  try {
    const report = auditDeploymentBundle(bundle);
    process.stdout.write(JSON.stringify(report, null, 2) + '\n');
    process.exit(report.passed ? 0 : 1);
  } catch (err) {
    fail(err instanceof Error ? err.message : String(err));
  }
}

async function cmdReleaseCheck(filePath) {
  if (!filePath) fail('missing release manifest JSON file path');
  const resolved = path.resolve(filePath);
  if (!fs.existsSync(resolved)) fail(`file not found: ${filePath}`);
  let manifest;
  try {
    manifest = JSON.parse(fs.readFileSync(resolved, 'utf8'));
  } catch (err) {
    fail(`invalid JSON in ${filePath}: ${err instanceof Error ? err.message : String(err)}`);
  }
  const probes = {};
  for (const [id, res] of Object.entries(manifest.staticResults || {})) {
    probes[id] = () => res;
  }
  try {
    const report = await verifyControlledRelease(manifest, probes);
    process.stdout.write(JSON.stringify(report, null, 2) + '\n');
    process.exit(report.passed ? 0 : 1);
  } catch (err) {
    fail(err instanceof Error ? err.message : String(err));
  }
}

const { cmd, target, flags } = parseArgs(process.argv);
if (cmd === 'verify') cmdVerify(target);
else if (cmd === 'repair') cmdRepair(target, flags);
else if (cmd === 'medallion') cmdMedallion(target, flags);
else if (cmd === 'compact') cmdCompact(target, flags);
else if (cmd === 'preflight') cmdPreflight(target);
else if (cmd === 'release-check') await cmdReleaseCheck(target);
else fail(`unknown command '${cmd || ''}' (expected verify | repair | medallion | compact | preflight | release-check)`);
