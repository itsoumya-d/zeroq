import test from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { execFileSync, spawnSync } from 'node:child_process';
import { auditDeploymentBundle } from '../dist/index.mjs';

const CLI_PATH = path.resolve('bin/zeroq-cli.mjs');

const HARDENED_BUNDLE = {
  environment: 'prod',
  iacProvider: 'bicep',
  pipeline: {
    ciProvider: 'github-actions',
    testsEnabled: true,
    approvalGateRequired: true,
    artifactSigned: true,
  },
  resources: [
    {
      name: 'lms-api-app',
      kind: 'azure-app-service',
      tlsMinVersion: '1.2',
      publicNetworkAccess: 'Disabled',
      privateEndpoint: true,
      managedIdentity: true,
      secrets: { DB_CONN: '@Microsoft.KeyVault(SecretUri=https://vault.example/secrets/db)' },
    },
    {
      name: 'platform-sql',
      kind: 'azure-sql',
      tlsMinVersion: '1.3',
      publicNetworkAccess: 'Disabled',
      privateEndpoint: true,
      managedIdentity: true,
      secrets: {},
    },
  ],
};

test('Cloud Platform & Deployment Preflight Controls', async (t) => {
  await t.test('normal case: hardened prod Bicep bundle passes 6/6 and flawed bundle flags all 6 controls with runbook actions', () => {
    const ok = auditDeploymentBundle(HARDENED_BUNDLE);
    assert.equal(ok.passed, true);
    assert.equal(ok.score, 100);
    assert.equal(ok.resourcesChecked, 2);
    assert.equal(ok.controlsEvaluated, 6);
    assert.deepEqual(ok.findings, []);

    const flawed = auditDeploymentBundle({
      environment: 'prod',
      iacProvider: 'bicep',
      pipeline: { ciProvider: 'azure-devops', testsEnabled: false, approvalGateRequired: false, artifactSigned: false },
      resources: [
        {
          name: 'open-db',
          kind: 'azure-sql',
          tlsMinVersion: '1.0',
          publicNetworkAccess: 'Enabled',
          privateEndpoint: false,
          managedIdentity: false,
          secrets: { ADMIN_PASSWORD: 'SuperSecretPlaintextValue123!' },
        },
      ],
    });
    assert.equal(flawed.passed, false);
    assert.equal(flawed.score, 17);
    const controlIds = new Set(flawed.findings.map((f) => f.controlId));
    assert.ok(controlIds.has('tls_min_version'));
    assert.ok(controlIds.has('network_boundary_exposure'));
    assert.ok(controlIds.has('managed_identity_auth'));
    assert.ok(controlIds.has('plaintext_secret_leak'));
    assert.ok(controlIds.has('pipeline_delivery_controls'));
    for (const f of flawed.findings) {
      assert.ok(f.runbookAction && f.runbookAction.length > 10);
    }
  });

  await t.test('empty input: flags empty resources array as resource_inventory_nonempty and throws TypeError on null bundle', () => {
    assert.throws(() => auditDeploymentBundle(null), TypeError);
    const emptyRes = auditDeploymentBundle({
      environment: 'staging',
      iacProvider: 'terraform',
      pipeline: { ciProvider: 'github-actions', testsEnabled: true, approvalGateRequired: true, artifactSigned: true },
      resources: [],
    });
    assert.equal(emptyRes.passed, false);
    assert.equal(emptyRes.findings[0].controlId, 'resource_inventory_nonempty');
  });

  await t.test('malformed input: throws TypeError on invalid environment, unsupported iacProvider, or non-array resources', () => {
    assert.throws(() => auditDeploymentBundle({ ...HARDENED_BUNDLE, environment: 'moon' }), TypeError);
    assert.throws(() => auditDeploymentBundle({ ...HARDENED_BUNDLE, iacProvider: 'pulumi-raw' }), TypeError);
    assert.throws(() => auditDeploymentBundle({ ...HARDENED_BUNDLE, resources: 'not-an-array' }), TypeError);
    assert.throws(() => auditDeploymentBundle({ ...HARDENED_BUNDLE, resources: [{ kind: 'vm' }] }), TypeError);
  });

  await t.test('boundary value: TLS 1.2 passes while 1.1 fails; publicNetworkAccess allowed in dev but blocked in prod without privateEndpoint', () => {
    const tls12 = auditDeploymentBundle({
      environment: 'dev',
      iacProvider: 'terraform',
      pipeline: { ciProvider: 'github-actions', testsEnabled: true, approvalGateRequired: false, artifactSigned: false },
      resources: [{ name: 'dev-app', kind: 'app', tlsMinVersion: '1.2', publicNetworkAccess: 'Enabled', managedIdentity: false }],
    });
    assert.equal(tls12.passed, true);

    const tls11 = auditDeploymentBundle({
      environment: 'dev',
      iacProvider: 'terraform',
      pipeline: { ciProvider: 'github-actions', testsEnabled: true, approvalGateRequired: false, artifactSigned: false },
      resources: [{ name: 'dev-app', kind: 'app', tlsMinVersion: '1.1', publicNetworkAccess: 'Enabled', managedIdentity: false }],
    });
    assert.equal(tls11.passed, false);
    assert.ok(tls11.findings.some((f) => f.controlId === 'tls_min_version'));
  });

  await t.test('dependency failure: CLI preflight fails cleanly on missing file, malformed JSON, and policy violations', () => {
    assert.throws(() => execFileSync('node', [CLI_PATH, 'preflight', '/nonexistent/bundle.json'], { encoding: 'utf8', stdio: 'pipe' }), /file not found/);
    const tmp = fs.mkdtempSync(path.join(os.tmpdir(), 'zeroq-preflight-'));
    try {
      const badJson = path.join(tmp, 'bad.json');
      fs.writeFileSync(badJson, '{not valid json', 'utf8');
      assert.throws(() => execFileSync('node', [CLI_PATH, 'preflight', badJson], { encoding: 'utf8', stdio: 'pipe' }), /invalid JSON/);

      const goodFile = path.join(tmp, 'hardened.json');
      fs.writeFileSync(goodFile, JSON.stringify(HARDENED_BUNDLE), 'utf8');
      const okOut = JSON.parse(execFileSync('node', [CLI_PATH, 'preflight', goodFile], { encoding: 'utf8' }));
      assert.equal(okOut.passed, true);
      assert.equal(okOut.score, 100);

      const badBundleFile = path.join(tmp, 'flawed.json');
      fs.writeFileSync(badBundleFile, JSON.stringify({
        ...HARDENED_BUNDLE,
        pipeline: { ciProvider: 'github-actions', testsEnabled: false, approvalGateRequired: false, artifactSigned: false },
      }), 'utf8');
      const run = spawnSync('node', [CLI_PATH, 'preflight', badBundleFile], { encoding: 'utf8' });
      assert.equal(run.status, 1);
      const parsed = JSON.parse(run.stdout);
      assert.equal(parsed.passed, false);
      assert.ok(parsed.findings.some((f) => f.controlId === 'pipeline_delivery_controls'));
    } finally {
      fs.rmSync(tmp, { recursive: true, force: true });
    }
  });

  await t.test('property invariant: score in [0, 100], passed iff findings empty, finite non-negative elapsedMs', () => {
    const sampleBundles = [
      HARDENED_BUNDLE,
      { ...HARDENED_BUNDLE, resources: [] },
      { ...HARDENED_BUNDLE, environment: 'hybrid', resources: [{ name: 'hv-node', kind: 'hyperv-vm', tlsMinVersion: '1.0', publicNetworkAccess: 'Enabled', managedIdentity: false }] },
    ];
    for (const b of sampleBundles) {
      const r = auditDeploymentBundle(b);
      assert.ok(r.score >= 0 && r.score <= 100);
      assert.equal(r.passed, r.findings.length === 0);
      assert.ok(Number.isFinite(r.elapsedMs) && r.elapsedMs >= 0);
    }
  });
});
