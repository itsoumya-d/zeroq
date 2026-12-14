#!/usr/bin/env node
import path from 'node:path';
import { compactFileAndVerifyCompliance } from './adapter.mjs';

const args = process.argv.slice(2);
let fixture = path.resolve(path.dirname(new URL(import.meta.url).pathname), 'fixtures', 'events.json');
let key = 'trade_id';
let partition = 'daily';
let certiflowUrl = process.env.CERTIFLOW_AI_URL;

for (let i = 0; i < args.length; i += 1) {
  if (args[i] === '--fixture') fixture = args[++i];
  else if (args[i] === '--key') key = args[++i];
  else if (args[i] === '--partition') partition = args[++i];
  else if (args[i] === '--certiflow-url') certiflowUrl = args[++i];
}

const t0 = performance.now();
const result = await compactFileAndVerifyCompliance(fixture, {
  businessKeyField: key,
  partitionStrategy: partition,
  certiflowUrl,
});
const elapsedMs = Number((performance.now() - t0).toFixed(2));
process.stdout.write(JSON.stringify({ elapsedMs, ...result }, null, 2) + '\n');
