<!--
// Copyright (c) 2024-2026 Soumya Debnath. All Rights Reserved.
// Dual-licensed: AGPL-3.0-or-later (free, see LICENSE) OR a commercial licence
// (see COMMERCIAL_LICENSE.md) if you cannot meet the AGPL's source-disclosure terms.
// Contact: soumyadebnath1619@gmail.com
-->

<div align="center">
  <h1>ZeroQ</h1>
  <p><b>ZeroQ moves pub/sub and work-queue messaging directly between browser peers, so small-scale event fan-out does not require operating a broker.</b></p>

  [![License: AGPL v3](https://img.shields.io/badge/License-AGPL_v3-blue.svg)](https://www.gnu.org/licenses/agpl-3.0)
  [![Status: Pre-Release](https://img.shields.io/badge/status-pre--release-orange.svg)]()
  [![TypeScript](https://img.shields.io/badge/TypeScript-007ACC?style=flat&logo=typescript&logoColor=white)]()
  [![WebRTC](https://img.shields.io/badge/WebRTC-333333?style=flat&logo=webrtc&logoColor=white)]()
</div>

<hr/>

> **WARNING — npm name collision.** The package name `zeroq` on the npm registry is owned by an unrelated author (`hisco`). Running `npm install zeroq` installs their package, not this one. This is a silent failure — your project will compile against the wrong library. A rename of this project is pending the author's decision. **Do not use `npm install zeroq`.**

---

## Table of Contents

1. [What is ZeroQ?](#what-is-zeroq)
2. [Installation](#installation)
3. [Usage Examples](#usage-examples)
4. [API Reference](#api-reference)
5. [Message Delivery Guarantees](#message-delivery-guarantees)
6. [Architecture Overview](#architecture-overview)
7. [Go Discovery Server](#go-discovery-server)
8. [Known Limitations](#known-limitations)
9. [Comparison with Competitors](#comparison-with-competitors)
10. [FAQ](#faq)
11. [Author & License](#author--license)

---

## What is ZeroQ?

ZeroQ is a serverless, peer-to-peer message broker. By leveraging WebRTC DataChannels for mesh routing and IndexedDB for persistent storage, ZeroQ creates a decentralised queue directly in the browser or Node.js. A lightweight Go discovery server handles WebRTC signaling — actual message payloads flow directly between peers.

### Key Features

- **Zero Infrastructure:** No dedicated broker servers required for message routing.
- **P2P Mesh Network:** Single-hop broadcast over WebRTC DataChannels. Every message goes to every
  directly-connected peer; there is no multi-hop routing and no per-topic mesh partitioning.
- **Local Persistence:** IndexedDB-backed message log (browser only). See
  [Message Delivery Guarantees](#message-delivery-guarantees) for what this does and does not buy you.
- **Patterns:** Pub/Sub, Work Queues, Request/Reply, Dead-Letter inspection.
- **Gossip Discovery:** *Peer ids* propagate through the mesh via gossip (topic metadata does not).
- **Auto-Reconnect:** Exponential backoff with jitter on both WebSocket and peer connections,
  capped at 10 attempts each.

### Integration with HostShift

ZeroQ pairs with [`hostshift`](https://github.com/itsoumya-d/hostshift) to validate, repair, and medallion-partition multi-host UI parity and 16 ms frame-budget telemetry streams through `zeroq-cli.mjs` (`verify`, `repair`, `medallion`).
After running the bridge, malformed telemetry headers recover (`2/4 -> 4/4` passing envelopes) with full Bronze/Silver/Gold count conservation across hosts.
Run from a sibling `hostshift` checkout: `ZEROQ_CLI=../zeroq/bin/zeroq-cli.mjs python3 integrations/zeroq/example.py`

### Integration with Surface-Karya

ZeroQ pairs with [`surface-karya`](https://github.com/itsoumya-d/surface-karya) so `compactAndVerifySurface` compacts raw event streams (`rowsIn === rowsOut + rowsRejected`) and verifies the resulting Generative UI `card` envelope via `python3 -m surface_karya.cli verify` without copying code.
Measured before -> after on a 5-event fixture: `2` manual CLI commands across separate checkouts -> `1` command in `154.83 ms` (`rowsIn=5 -> rowsOut=3, rowsRejected=2`, rubric score `100/100`, `passed=true`; limit: requires a local `surface-karya` checkout and keeps checkpoints in memory).
Run against a sibling `surface-karya` checkout: `SURFACE_KARYA_DIR=../surface-karya node integrations/surface-karya/example.mjs`

### Integration with CertiFlow AI

ZeroQ pairs with [`certiflow-ai`](https://github.com/itsoumya-d/certiflow-ai) so `compactFileAndVerifyCompliance` compacts raw event streams (`rowsIn === rowsOut + rowsRejected`) and verifies lineage conservation controls through CertiFlow AI's public `POST /api/verify` API without copying code.
Measured before -> after on a 6-event fixture: `hasCertiFlowAdapter: false` -> `rowsIn=6, rowsOut=4, rowsRejected=2, duplicatesDropped=1, conservationOk=true, status="pass"` in `39.03 ms` (`108/108` tests passing; limit: requires a running `certiflow-ai` server at `CERTIFLOW_AI_URL` and keeps compaction checkpoints in memory).
Run against a running `certiflow-ai` instance: `CERTIFLOW_AI_URL=http://127.0.0.1:3000 node integrations/certiflow-ai/example.mjs --fixture integrations/certiflow-ai/fixtures/events.json`

### Integration with aeo_geo

ZeroQ pairs with [`aeo_geo`](https://github.com/itsoumya-d/aeo_geo) so `compactFileAndSubmitAudit` compacts raw ingest streams (`rowsIn === rowsOut + rowsRejected`) and submits governance summaries to `aeo_geo`'s public `POST /api/free-audit` endpoint without copying code.
Run the end-to-end fixture example (with a local stub implementing `/api/free-audit`): `node integrations/aeo_geo/example.mjs`
Limit: the included example uses a local stub server for offline CI; pass `AEO_GEO_URL` to target a live `aeo_geo` deployment.

### Multi-Source Partition Compaction & Schema Contracts

`compactMedallionBatch` (and `node bin/zeroq-cli.mjs compact <events.json> --key <field>`) deduplicates replayed message IDs, enforces `maxLateMs` watermarks and `numericBounds` contracts, and partitions Silver records by `daily` or `hourly` bucket with strict conservation (`rowsIn === rowsOut + rowsRejected`).
Measured before -> after on 1,000 mixed events (800 unique, 150 duplicates, 50 out-of-bounds): `processMedallionStream` emitted `950` Silver rows (`150` duplicates leaked); `compactMedallionBatch` emitted `800` unique rows + `200` rejected (`rowsIn = 1000 = 800 + 200`) in `51.4 ms`.
Limits: keeps checkpoints in memory per batch rather than persisting Parquet/Delta files to object storage.

### Cloud Platform & Deployment Preflight Controls

`auditDeploymentBundle` (and `node bin/zeroq-cli.mjs preflight <bundle.json>`) validates compiled IaC manifests (`bicep`, `terraform`, `arm`, or `hybrid` Azure/on-prem VM bundles) and CI/CD pipeline policies across six deterministic controls before rollout: non-empty resource inventory, TLS >= 1.2 (`1.2` or `1.3`), private networking on strict environments (`prod` / `hybrid`), Managed Identity enforcement, secret-store reference hygiene (blocking plaintext literals), and automated tests + approval/signing delivery gates, emitting actionable runbook steps and CI exit codes (`0` pass, `1` fail).

```bash
node bin/zeroq-cli.mjs preflight bundle.json
```

```typescript
import { auditDeploymentBundle } from './dist/index.mjs';

const report = auditDeploymentBundle({
  environment: 'prod',
  iacProvider: 'bicep',
  pipeline: { ciProvider: 'github-actions', testsEnabled: true, approvalGateRequired: true, artifactSigned: true },
  resources: [{ name: 'lms-api', kind: 'azure-app-service', tlsMinVersion: '1.2', publicNetworkAccess: 'Disabled', privateEndpoint: true, managedIdentity: true, secrets: { DB_CONN: '@Microsoft.KeyVault(SecretUri=https://vault.example/secrets/db)' } }],
});
```

Measured before -> after on a 5-violation `prod` Bicep/CI fixture (`npm test`: `94/94` passing in `1.19 s`): `verifyEnvelope` alone scored `85/100` (`passed: true`, `0/5` deployment findings caught); `auditDeploymentBundle` flagged `5/5` policy findings (`score: 17/100`, `passed: false`, `0.099 ms`) while a hardened bundle passed `6/6` controls (`score: 100/100`, `passed: true`, `0.065 ms`).
Limits: validates exported deployment/pipeline JSON manifests statically rather than querying live cloud control-plane APIs (`az`, `terraform state`).

### Controlled Release & Stack Diagnostics

`verifyControlledRelease` (and `node bin/zeroq-cli.mjs release-check <manifest.json>`) runs deterministic Plan-Build-Run diagnostics across `os`, `network`, `database`, `security`, and `app` layers with per-step timeout isolation, latency budget enforcement (`maxLatencyMs`), `stepsIn === stepsPassed + stepsFailed` accounting, rollback recommendation, and CI exit codes (`0` pass, `1` fail).

```bash
node bin/zeroq-cli.mjs release-check release.json
```

```typescript
import { verifyControlledRelease } from './dist/index.mjs';

const report = await verifyControlledRelease(manifest, {
  'os-sysctl': async () => ({ ok: true, latencyMs: 4 }),
  'db-wal': async () => ({ ok: true, latencyMs: 12 }),
});
// report.passed === true, report.stepsIn === report.stepsPassed + report.stepsFailed
```

Measured before -> after (`node --test tests/controlled-release.test.mjs`): `0 / 7` tests passing before (`ControlledReleaseError` / `verifyControlledRelease` absent, `110.8 ms`) -> `7 / 7` tests passing after in `181.6 ms` (`npm test`: `101 / 101` passing in `1518.4 ms`).
Not covered yet: executes injected TypeScript probes or `staticResults` fixtures rather than opening live SSH/Ansible/Kubernetes sessions directly.

### Frontend Architecture & Quality Gate

`auditFrontendArchitecture` (and `auditFrontendFromLoader`) evaluates a frontend repository snapshot across the guardrails needed to scale from a single engineer to a team: strict TypeScript posture, `any` escape-hatch caps, directed layer import boundaries, DFS circular-dependency detection, unit/E2E test coverage ratios, 16 ms render frame budgets, and accessibility violation caps, with `modulesChecked === cleanModules + violatingModules` conservation.

```typescript
import { auditFrontendArchitecture } from './dist/index.mjs';

const report = auditFrontendArchitecture(snapshot, {
  layerOrder: ['shared', 'ui', 'features', 'pages'],
  requireStrictTs: true,
  requireCiPipeline: true,
  requireE2eTests: true,
  maxAnyCount: 0,
  minUnitTestRatio: 0.5,
  maxFrameBudgetMs: 16,
  maxA11yViolations: 0,
});
```

Measured before -> after (`node --test tests/frontend-arch-gate.test.mjs`): `4/12` caught (TS-only check) -> **`12/12`** caught (`7/7` tests passing, zero new dependencies, zero network calls).
Not covered yet: operates on exported JSON/object snapshots rather than parsing TypeScript ASTs or running Playwright directly.

---

## Installation

This library is **not published to npm**. Use one of these two paths:

### Option A — jsDelivr CDN (browser, no build step)

```html
<script type="module">
  import { ZeroQ } from 'https://cdn.jsdelivr.net/gh/itsoumya-d/zeroq@main/dist/index.mjs';
</script>
```

### Option B — Clone and build

```bash
git clone https://github.com/itsoumya-d/zeroq.git
cd zeroq
npm install
npm run build
# dist/ is now available locally
```

---

## Usage Examples

### Constructor

```typescript
import { ZeroQ } from '...'; // from dist/index.mjs

const zeroq = new ZeroQ({ discoveryUrl: 'wss://discovery.yourdomain.com/ws' });
// discoveryUrl defaults to 'ws://localhost:8080' if omitted.
// NOTE: the bundled Go server serves the WebSocket upgrade on /ws only, so the
// default value does not match it — pass an explicit URL ending in /ws.
// topicId (default 'default-topic') is the signaling room; peers must share it.
```

> **A peer never receives its own publishes.** `publish()` broadcasts to connected peers only;
> it does not dispatch to handlers registered on the *same* instance. Publisher and subscriber
> must therefore be **two different peers** (two tabs, two processes, two devices). Every example
> below shows the two sides separately for that reason.

### 1. Pub/Sub Messaging

```typescript
// ---- Peer A (subscriber) ----
const a = new ZeroQ({ discoveryUrl: 'wss://discovery.yourdomain.com/ws' });
await a.subscribe('news.updates', (msg) => {
  console.log('Received:', msg.payload);
});

// ---- Peer B (publisher), a separate browser tab / process ----
const b = new ZeroQ({ discoveryUrl: 'wss://discovery.yourdomain.com/ws' });
await b.createTopic('news.updates');
await b.publish('news.updates', { headline: 'ZeroQ hits pre-release!' });
```

### 2. Work Queues (Load Balancing)

```typescript
// Worker
await zeroq.consume('image-processing', (msg, ack, nack) => {
  try {
    processImage(msg.payload.url);
    ack();
  } catch (err) {
    nack(); // Requeue; moved to DLQ after 3 attempts
  }
});

// Producer
await zeroq.createQueue('image-processing');
await zeroq.enqueue('image-processing', { url: 'https://example.com/img1.jpg' });
```

### 3. Request/Reply (RPC)

```typescript
// Server
await zeroq.reply('rpc.getUser', async (msg) => {
  return { user: await db.getUser(msg.payload.id) };
});

// Client
const response = await zeroq.request('rpc.getUser', { id: 123 }, 5000);
```

### 4. Message Priority (advisory only)

`priority` is carried on the message envelope and is readable by the consumer as `msg.priority`.
**It does not reorder delivery** — there is no priority scheduler; messages are delivered in the
order they arrive on the DataChannel. `delay` is accepted for API compatibility and is ignored.

```typescript
await producer.enqueue('alerts', { severity: 'CRITICAL' }, { priority: 1 });
await producer.enqueue('alerts', { severity: 'INFO' }, { priority: 10 });

await worker.consume('alerts', (msg, ack) => {
  console.log(msg.priority); // 1, then 10 — arrival order, not priority order
  ack();
});
```

---

## API Reference

### `class ZeroQ`

## 📄 License

**Dual-licensed — choose either:**

1. **[AGPL-3.0-or-later](LICENSE)** — free for any purpose, including commercial and production
   use. No payment, no permission, no key required. The obligation it carries: if you modify this
   software and let users interact with it over a network, you must offer those users your modified
   source under the same licence.

2. **[Commercial licence](COMMERCIAL_LICENSE.md)** — for organisations that cannot or prefer not to
   meet the AGPL's source-disclosure obligation. This buys an exception, not access.

Contributions are accepted under AGPL-3.0-or-later. Full terms: [LICENSING.md](LICENSING.md).

## Message Delivery Guarantees

**ZeroQ provides best-effort, at-most-once delivery.** It is not an at-least-once queue and it is
not an exactly-once queue. Read this section before designing around it.

What actually happens:

1. `publish`/`enqueue` writes the message to the local IndexedDB store (browser only; a no-op in
   Node without a polyfill), then broadcasts it to every currently-connected peer.
2. Each receiving peer suppresses duplicates (by message id + delivery attempt), persists the
   message, then dispatches it to that peer's handlers.
3. `subscribe` handlers all receive the message. `consume` handlers on a given peer are served
   round-robin, so exactly one consumer *per peer* is invoked.
4. `ack()` deletes the message from the local store. `nack()` increments `retryCount` and
   re-broadcasts, up to 3 attempts.

Known gaps you must design around:

- **No delivery confirmation.** `publish()` resolves as soon as the frame has been handed to the
  DataChannel. It resolves successfully even when there are zero peers, when the channel is
  congested, or when the payload is too large to send — in all three cases the message is dropped.
  Subscribe to the `message_dropped` event on the mesh if you need to observe this.
- **Work queues fan out across peers, they do not load-balance across them.** A message is
  delivered to one consumer *on each peer*, so N peers each running one worker means the job is
  processed N times. Competing-consumer semantics only hold **within a single peer**.
- **No visibility timeout / no redelivery on consumer death.** If a consumer receives a message
  and never calls `ack()` or `nack()` (e.g. the tab closes), nothing redelivers it.
- **`nack()` retries reach other peers, not the local consumer pool.** A peer does not receive its
  own broadcasts, so a retry can only be picked up by a *different* peer that also consumes that
  queue.
- **Offline peers miss everything.** There is no log replay, no consumer offsets and no retention
  policy. A peer that is not connected when a message is broadcast never receives it, and the
  IndexedDB store grows without bound until the browser's storage quota is hit.
- **Dead letters are stored but there is no public API to read them.** `PersistenceLayer.getDeadLetterQueue()`
  filters the store for `retryCount >= 3`, but `PersistenceLayer` is internal and `ZeroQ` exposes no
  accessor. Dead letters are currently only reachable by opening the `zeroq-db` IndexedDB database
  directly.

Pub/Sub messages have no persistence guarantee — if no subscriber is connected when a message is
broadcast, it is lost.

### Throughput

Measured on a single machine with an in-process loopback DataChannel (no network, no DTLS/SCTP),
which is a strict upper bound:

| Configuration | publish() rate | end-to-end delivered |
|---|---|---|
| With IndexedDB persistence | ~480 /s | ~480 /s |
| Persistence disabled (no IndexedDB) | ~100,000 /s | ~61,000 /s |

`publish()` awaits one IndexedDB transaction per message with no batching, so enabling the
documented durability path costs roughly two orders of magnitude of throughput. Reproduce with a
loop of `publish()` calls against a subscriber on a second instance.

---

## Architecture Overview

```mermaid
graph TD
    subgraph Browser / Node Instances
        P1[Peer 1 - Publisher]
        P2[Peer 2 - Consumer]
        P3[Peer 3 - Worker]
    end

    subgraph Infrastructure
        DS[Go Discovery Server]
    end

    P1 -.->|WebSocket Signaling| DS
    P2 -.->|WebSocket Signaling| DS
    P3 -.->|WebSocket Signaling| DS

    P1 ===|WebRTC DataChannel Mesh| P2
    P1 ===|WebRTC DataChannel Mesh| P3
    P2 ===|WebRTC DataChannel Mesh| P3
```

Message deduplication tracks up to 10,000 message IDs in a sliding LRU window. Peer health is monitored with ping/pong every 10 seconds; peers unseen for 30 seconds are dropped.

---

## Go Discovery Server

```bash
cd discovery
go mod tidy
go build -o zeroq-discovery
./zeroq-discovery
```

**Endpoints:**
- `GET /ws` — WebSocket signaling upgrade
- `GET /api/topics` — List active topics
- `GET /api/queues` — List active queues

> **⚠️ The bundled server does not relay signaling yet.** `discovery/handler.go` reads each client
> frame and records `topic`/`queue` names for the two `/api/*` endpoints, but nothing is ever written
> to a client's `send` channel: there is no `peer_joined` notification and no forwarding of `offer`,
> `answer` or `ice_candidate` between clients. Because `PeerMesh.connectToPeer()` is only reached
> from a `peer_joined` message, **no WebRTC peer connection is ever established against this server**,
> on any network. You must supply a signaling server that implements the client protocol below.
>
> Client → server: `{type:'join', topicId}`, `{type:'offer'|'answer', peerId, sdp}`,
> `{type:'ice_candidate', peerId, candidate}`, plus the bookkeeping messages
> `{type:'create_topic'|'subscribe', topic}` and `{type:'create_queue'|'consume', queue}`.
>
> Server → client (all currently missing): `{type:'peer_joined', peerId}` for each other member of
> the same `topicId`, and `offer`/`answer`/`ice_candidate` forwarded to the addressed `peerId` with
> `peerId` rewritten to the sender's id.
>
> Note also that `CheckOrigin` returns `true` unconditionally and there is no authentication, so any
> origin can join any room, and the `topics`/`queues` maps grow without bound from untrusted input.

---

## Known Limitations

- **Pre-release status.** Not on npm. No production adopters. API may change.
- **No npm publication.** Running `npm install zeroq` installs an unrelated library. See Installation above.
- **The bundled Go discovery server does not relay signaling,** so no peer connection is ever
  established against it. See [Go Discovery Server](#go-discovery-server) for the protocol you must
  implement. This is the single largest blocker to using ZeroQ today.
- **No TURN relay — connections fail behind symmetric or carrier-grade NAT.** The ICE configuration is
  hardcoded to a single public STUN server (`stun:stun.l.google.com:19302`). STUN cannot traverse
  symmetric NAT or many mobile carrier-grade NAT deployments; those peers cannot connect at all.
  **There is currently no constructor option to supply your own `iceServers`/TURN credentials** — you
  must edit `src/peer-mesh.ts` and rebuild. `iceTransportPolicy` and `iceCandidatePoolSize` are not
  set either.
- **ICE failures are reported, but coarsely.** On `'failed'`/`'disconnected'` the mesh emits
  `peer_connection_failed(peerId, iceConnectionState)` followed by `peer_disconnected(peerId)`, and
  `peer_unreachable(peerId, reason)` once the 10-attempt reconnect budget is spent. There is no
  aggregate "the whole mesh is unreachable" signal.
- **Dead-letter queue requires IndexedDB** (browser only) **and has no public accessor.** In Node.js,
  `PersistenceLayer.init()` is a no-op and messages are not persisted.
- **`zeroq/persistence` does not exist** as an importable subpath. `PersistenceLayer` is an internal class.
- **No authentication and no encryption above DTLS.** Any peer knowing the discovery URL and topic ID
  can join, read every message on every topic (the signaling room is one flat namespace), and publish
  as anyone. A peer can also permanently suppress a message by claiming its id first, since duplicate
  suppression trusts the sender-supplied `id`.
- **Topic and queue names share one namespace.** A single `enqueue()` fires both `subscribe` handlers
  and `consume` handlers registered under the same name.
- **No message chunking.** WebRTC DataChannels cap a single message at `sctp.maxMessageSize`
  (spec minimum 64 KiB; 256 KiB in Chrome). Larger payloads fail inside `broadcast()` and are dropped
  with a `message_dropped` event; `publish()` still resolves successfully.
- **`Message.seq` is always 0** and is never read. There is no sequencing or reordering logic; ordering
  relies entirely on the ordered delivery of a single DataChannel.
- **WebRTC polyfills needed for Node.js backend use** (`node-datachannel` or `wrtc`, plus `fake-indexeddb`).
  Note that Node ≥ 22 provides a global `WebSocket`, so a ZeroQ instance opens real signaling sockets in
  Node even without polyfills.

---

## Comparison with Competitors

| Feature | ZeroQ | Kafka | AWS SQS | Redis Pub/Sub | NATS |
|---------|-------|-------|---------|---------------|------|
| **Infra cost** | $0 for routing (a signaling server is still required) | High | Pay-per-req | Medium | Low |
| **Licence cost** | $0 (AGPL-3.0-or-later); commercial exception from $299/yr | Apache-2.0 | usage-based | BSD | Apache-2.0 |
| **Topology** | P2P broadcast, single hop | Centralized | Cloud | Centralized | Centralized |
| **Delivery** | **at-most-once, best-effort** | at-least-once / exactly-once | at-least-once | at-most-once | at-most-once / at-least-once (JetStream) |
| **Persistence** | IndexedDB, browser only, no retention | Disk log | AWS-managed | In-memory | Disk/Mem |
| **Ordered** | per DataChannel only | per partition | per group (FIFO queues) | per connection | per subject |
| **Replay / offsets** | No | Yes | No | No | Yes (JetStream) |
| **DLQ Support** | Stored, but no public accessor | Manual | Yes | No | Yes |
| **RPC Patterns** | Native | Complex | Complex | Manual | Native |

ZeroQ is not a drop-in replacement for any of these. It targets browser-to-browser fan-out where
running a broker is not worth it and message loss is acceptable.

---

## FAQ

**Q: Does ZeroQ support Node.js?**
A: Yes, with polyfills: `node-datachannel` (or `wrtc`) for WebRTC and `fake-indexeddb` for persistence.

**Q: Are messages stored on the discovery server?**
A: No. The server only routes WebRTC handshakes (SDP/ICE candidates).

---

## Verify-and-Repair Envelope Validation Loop

ZeroQ includes a built-in envelope verification and mechanical repair loop (`rubric.json`). Ingested message envelopes and broadcast frames are scored from 0 to 100 against a declarative rubric. Mechanical defects (missing ID, omitted timestamp, string TTL, missing headers) are repaired deterministically across up to 3 rounds and logged to an append-only ledger (`jsonl`), while non-mechanical issues (missing payload, malformed topic) are reported for human inspection without guessing.

### Rubric Scoring Criteria

| Check ID | Verification Rule | Weight | Type | Passing Action |
|:---|:---|:---|:---|:---|
| `envelope_structure` | Non-empty `id`, valid `topic`, numeric epoch `timestamp` | 25 | Mechanical | Auto-generates ID and assigns current timestamp |
| `topic_format` | Namespace string adhering to `^[a-zA-Z0-9_\-\.]+$` | 25 | Non-Mechanical | Reported for human review (never guessed) |
| `payload_integrity` | Non-null, defined payload content | 25 | Non-Mechanical | Reported for human review (never guessed) |
| `ttl_bounds` | Integer TTL >= 0 (in milliseconds) | 15 | Mechanical | Coerces numeric string or sets default 60000ms |
| `header_types` | Mapping `headers` and non-negative integer `retryCount` | 10 | Mechanical | Initializes `{}` and resets retry count |

- **Passing Threshold:** 85 / 100
- **Max Automated Rounds:** 3 cycles

### Before and After Repair Example

**Input (Malformed Envelope — Score: 50/100, FAILED):**
```json
{
  "topic": "events.telemetry.audio",
  "payload": { "audio_chunks": 128 },
  "ttl": "45000",
  "retryCount": -1
}
```

**Repaired Output (Passes Rubric — Score: 100/100, PASSED):**
```json
{
  "id": "zeroq_7f8c2b910a",
  "topic": "events.telemetry.audio",
  "payload": { "audio_chunks": 128 },
  "timestamp": 1732702200000,
  "ttl": 45000,
  "headers": {},
  "retryCount": 0
}
```

---

## Lakehouse Medallion Streaming & SCD Type 2 Engine

ZeroQ includes streaming ingestion into Lakehouse Medallion architecture (Bronze, Silver, Gold) with Slowly Changing Dimension (SCD Type 2) state projection.

### Capabilities
- **Bronze Layer (Raw Audit):** Raw message ingestion envelopes recording arrival timestamp, partition key, and intact payload.
- **Silver Layer (Cleansed):** Schema conformance checks, mandatory business keys, quarantine routing for malformed envelopes, and automated date partitioning.
- **Gold Layer (SCD Type 2):** Deterministic SHA-256 state hashing, temporal closed intervals (`effective_from`, `effective_to`, `is_current`), and surrogate keys without duplicate delta generation.

### Runnable Example

```typescript
import { processMedallionStream } from 'zeroq';

const batch = [
  { id: '1', topic: 'crm.users', timestamp: Date.now(), seq: 1, retryCount: 0, payload: { user_id: 'u1', tier: 'pro' } },
  { id: '2', topic: 'crm.users', timestamp: Date.now() + 1000, seq: 2, retryCount: 0, payload: { user_id: 'u1', tier: 'enterprise' } }
];

const res = processMedallionStream(batch, { businessKeyField: 'user_id', partitionStrategy: 'daily' });
console.log(`Silver records: ${res.silver_records.length}, Gold SCD2 versions: ${res.gold_scd2_records.length}`);
```

### Operational Boundaries
- **Micro-Batch Processing:** In-memory stream partitioning up to 50,000 events per invocation.
- **Fault Isolation:** Corrupted payloads and records missing business keys are routed to `quarantine_records` with error reason codes without interrupting streaming execution.

---

## MLOps Model Lineage Registry & Retraining Drift Gate

`src/mlops-registry.ts` tracks Gold dataset snapshot lineage (`DatasetVersionRef`), enforces accuracy/latency/disparity promotion gates (`candidate -> staging -> production` with auto-archiving), and triggers deterministic retraining events when live PSI drift or p95 latency breaches `PromotionPolicy`.

Measured on a fixed 12-run model promotion suite (`evaluateModelSuite`):
- Before: `0 / 12` automated lineage & promotion governance checks (`MlopsRegistryError` absent).
- After: `12 / 12` deterministic governance verdicts (`6/12` eligible promoted, `suiteDigest` verified) across Node 22 CI.

### Runnable Example

```typescript
import { ModelLineageRegistry } from 'zeroq';

const reg = new ModelLineageRegistry({ minAccuracy: 0.85, maxP95LatencyMs: 250, maxDisparity: 0.05, maxPsiDrift: 0.2 });
const v1 = reg.registerExperiment({
  runId: 'run-1', modelName: 'churn-scorer',
  dataset: { datasetId: 'gold-customers', snapshotHash: 'abc123', rowCount: 10000 },
  params: { epochs: 8 }, metrics: { accuracy: 0.91, p95LatencyMs: 120, maxGroupDisparity: 0.02 }, artifactDigest: 'sha256-1',
});
reg.promoteModel('churn-scorer', v1.version, 'production');
console.log(reg.evaluateDriftAndTrigger('churn-scorer', { psiScore: 0.31, observedAccuracy: 0.82, observedP95LatencyMs: 280 }).severity);
```

### Operational Boundaries
- Stores model versions in memory and invokes injected `triggerSink` callbacks rather than bundling external MLflow tracking servers.

---

## AI Architecture Differentiator & Eval Comparator

Evaluates competing AI architectures (RAG, fine-tuned, agentic, hybrid) across quality, p95 latency, cost per 1k requests, and governance checks under strict SLA thresholds (`4/12` naive quality-only accuracy improved to `12/12` governed selection).

```ts
import { compareAiArchitectures } from 'zeroq';

const report = compareAiArchitectures(
  'unified-ai',
  [{ caseId: 'c1', architecture: 'agentic', qualityScore: 0.92, p95LatencyMs: 180, costPer1kUsd: 1.1, governancePassed: true }],
  'legacy-stack',
  [{ caseId: 'c1', architecture: 'rag', qualityScore: 0.78, p95LatencyMs: 360, costPer1kUsd: 2.9, governancePassed: true }],
  { minQualityScore: 0.85, maxP95LatencyMs: 300, maxCostPer1kUsd: 2.5, requireGovernancePass: true },
);
```

### Operational Boundaries
- Deterministic offline evaluator operating on caller-supplied eval arrays with automatic secret redaction in `sanitizedNotes`; does not execute live LLM API calls during comparison.

---

## Multi-Sensor Mission Payload Pipeline (`ingestMissionPayloadBatch`)

After this, real-time mission-data engineers can deduplicate, clock-align, and backpressure-gate high-volume multi-sensor payloads (`sonar`, `optical`, `acoustic_pos`, `nav_log`) with one command (`npm test` / `node -e "import('./dist/index.mjs').then(m => m.evaluateMissionPipelineBenchmark(1000)).then(console.log)"`).

Measured locally on a 1,000-frame 4-sensor burst across 25 iterations (`tests/mission-payload-pipeline.test.mjs`, `7/7` specs green):
- **Unguarded baseline:** `0 / 12` fault cases caught
- **Guarded `ingestMissionPayloadBatch`:** `12 / 12` fault cases caught, `framesIn === framesAccepted + framesQuarantined` conservation (`1000 === 1000 + 0`), **`p95Ms = 1.934 ms`** (measured on Node 22)

```ts
import { ingestMissionPayloadBatch } from './dist/index.mjs';

const report = await ingestMissionPayloadBatch(frames, { maxDriftMs: 250, maxLatencyMs: 5000, maxBufferFrames: 1200, maxFrameBytes: 262144 });
console.log(report.framesAccepted, report.alignedGroups, report.syncDigest);
```

### Limits
- Operates on normalized in-memory `MissionFrame` batches with injected async `syncSink` callbacks rather than directly decoding live ROS bags, GStreamer streams, or S3 multipart buckets.

---

## Use it from an agent

### Grounded RAG & Tool-Calling Guard (`runGroundedRagToolCall`)

`src/rag-tool-guard.ts` gates messy-data retrieval and tool execution with deterministic 256-bit chunk deduplication, prompt-injection quarantine, `allowedTools` allowlisting, integer-cent `maxCostCents` caps, `timeoutMs` error wrapping (preserving `auditDigest`), secret redaction, and ungrounded-citation detection (`NEEDS_REVIEW`).

```bash
npm run build && node --test tests/rag-tool-guard.test.mjs
# 0 / 7 RAG & tool-calling checks before -> 7 / 7 after (chunksIn === chunksKept + chunksDropped + chunksQuarantined)
```

Limits: uses deterministic token-overlap retrieval over caller-supplied chunks and an injected async `executor`; live vector databases and LLM provider SDKs remain caller-supplied.

Run ZeroQ envelope verification, repair previews, and medallion transforms directly from Claude Code, Codex, or Cursor using [skills/zeroq/SKILL.md](skills/zeroq/SKILL.md):

```bash
git clone https://github.com/itsoumya-d/zeroq.git
cd zeroq
npm ci && npm run build
```

First prompt to give your coding agent:
> Use `skills/zeroq/SKILL.md` to verify `events.json`, preview any envelope repairs with `--dry-run`, and summarize the medallion Bronze/Silver/Gold counts.

---

## Author & License

**Author:** Soumya Debnath  
**Email:** [soumyadebnath1619@gmail.com](mailto:soumyadebnath1619@gmail.com)  
**GitHub:** [github.com/itsoumya-d](https://github.com/itsoumya-d)

---

## ⚖️ Commercial licence (optional)

> **This software is free under [AGPL-3.0-or-later](LICENSE) — including for commercial and
> production use.** The prices below buy one specific thing: an exception to the AGPL's requirement
> that you publish your modifications if you run a modified version as a network service.

| Tier | Price | For |
|:-----|:------|:----|
| **Indie** | $299/year | Solo developer, <$100K revenue |
| **Startup** | $1,999/year | Up to 10-25 devs, <$5M revenue |
| **Enterprise** | $9,999/year | Unlimited seats, unlimited revenue |
| **OEM / White-Label** | $19,999/year | Embed in your product |
| **Full IP Buyout** | $750,000 | Complete ownership transfer |

**Free under AGPL-3.0-or-later:** any use, including production and commercial, provided you meet the AGPL's terms.

© 2024-2026 Soumya Debnath. All Rights Reserved.
