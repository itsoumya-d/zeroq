---
name: zeroq
description: Validate, repair, and run lakehouse medallion transformations over ZeroQ message envelopes from Claude Code, Codex, or Cursor using local CLI workflows.
---

# ZeroQ Agent Skill

Use this skill whenever an engineering task asks to validate ZeroQ message envelopes against the quality rubric, preview or apply mechanical repairs (`id`, `timestamp`, `ttl`, `retryCount`, `seq`), verify queue tests, or partition event streams into Bronze, Silver, and Gold SCD2 tables locally without spinning up a hosted broker. All commands operate locally against JSON files; any command that writes back to a file (`repair --write --yes`) requires explicit user approval first.

## Workflow Steps

1. **Install dependencies and build local bundles:**
   ```bash
   npm ci && npm run build
   ```
   Good result: exits `0` and generates `dist/index.mjs`, `dist/index.js`, and `dist/index.d.ts`.

2. **Run the repository test suite:**
   ```bash
   npm test
   ```
   Good result: exits `0` with all `node --test tests/*.test.mjs` suites passing.

3. **Verify an event-envelope JSON file (read-only):**
   ```bash
   node bin/zeroq-cli.mjs verify <path/to/events.json>
   ```
   Good result: prints JSON `{ total, passed, failed, minScore, results }` and exits `0` (`score >= 85` on every envelope), or exits `1` listing rubric violations.

4. **Preview mechanical envelope repairs (dry-run, no file changes):**
   ```bash
   node bin/zeroq-cli.mjs repair <path/to/events.json> --dry-run
   ```
   Good result: prints `{ dryRun: true, wrote: false, repairedCount, passedCount, results }` showing proposed repairs without modifying `<path/to/events.json>`. Stop and ask the user for confirmation before applying file edits.

5. **Apply approved mechanical repairs to disk (requires `--yes` approval flag):**
   ```bash
   node bin/zeroq-cli.mjs repair <path/to/events.json> --write --yes
   ```
   Good result: writes repaired message array back to `<path/to/events.json>` and prints `wrote: true` (exits `0` if every envelope now passes, `1` if non-mechanical violations like malformed topics remain). Refuses with exit `2` if `--yes` is omitted.

6. **Partition validated envelopes through the Medallion stream pipeline:**
   ```bash
   node bin/zeroq-cli.mjs medallion <path/to/events.json> --key <businessKeyField> --partition daily
   ```
   Good result: prints JSON `{ bronze_count, silver_count, gold_scd2_count, quarantine_count, result }` cleanly to stdout (`exit 0`). Use `--partition hourly` for hourly partitions.
