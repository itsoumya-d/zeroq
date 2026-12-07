#!/usr/bin/env node
import path from 'node:path';
import { compactFileAndVerifySurface } from './adapter.mjs';

const args = process.argv.slice(2);
let fixture = path.resolve(path.dirname(new URL(import.meta.url).pathname), 'fixtures', 'events.json');
let key = 'order_id';
let partition = 'daily';
let surfaceKaryaDir = process.env.SURFACE_KARYA_DIR;

for (let i = 0; i < args.length; i++) {
  if (args[i] === '--fixture') fixture = args[++i];
  else if (args[i] === '--key') key = args[++i];
  else if (args[i] === '--partition') partition = args[++i];
  else if (args[i] === '--surface-karya-dir') surfaceKaryaDir = args[++i];
}

const t0 = performance.now();
const result = compactFileAndVerifySurface(fixture, {
  businessKeyField: key,
  partitionStrategy: partition,
  surfaceKaryaDir,
});
const elapsedMs = Number((performance.now() - t0).toFixed(2));
process.stdout.write(JSON.stringify({ elapsedMs, ...result }, null, 2) + '\n');
