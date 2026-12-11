// Copyright (c) 2024-2026 Soumya Debnath. All Rights Reserved.
// Dual-licensed: AGPL-3.0-or-later OR Commercial License (see LICENSE / COMMERCIAL_LICENSE.md).

export type EnvironmentTarget = 'dev' | 'staging' | 'prod' | 'hybrid';
export type IacProvider = 'bicep' | 'terraform' | 'arm' | 'hybrid';

export interface PipelinePolicySpec {
  ciProvider: string;
  testsEnabled: boolean;
  approvalGateRequired: boolean;
  artifactSigned: boolean;
}

export interface CloudResourceSpec {
  name: string;
  kind: string;
  tlsMinVersion?: string;
  publicNetworkAccess?: 'Enabled' | 'Disabled';
  privateEndpoint?: boolean;
  managedIdentity?: boolean;
  secrets?: Record<string, string>;
}

export interface DeploymentBundleSpec {
  environment: EnvironmentTarget;
  iacProvider: IacProvider;
  pipeline: PipelinePolicySpec;
  resources: CloudResourceSpec[];
}

export interface DeploymentControlFinding {
  controlId:
    | 'resource_inventory_nonempty'
    | 'tls_min_version'
    | 'network_boundary_exposure'
    | 'managed_identity_auth'
    | 'plaintext_secret_leak'
    | 'pipeline_delivery_controls';
  severity: 'critical' | 'high' | 'medium';
  resource: string;
  message: string;
  runbookAction: string;
}

export interface PlatformPreflightReport {
  passed: boolean;
  score: number;
  environment: EnvironmentTarget;
  iacProvider: IacProvider;
  resourcesChecked: number;
  controlsEvaluated: number;
  findings: DeploymentControlFinding[];
  runbookSummary: string[];
  elapsedMs: number;
}

const VALID_ENVS = new Set<string>(['dev', 'staging', 'prod', 'hybrid']);
const VALID_IAC = new Set<string>(['bicep', 'terraform', 'arm', 'hybrid']);
const STRICT_ENVS = new Set<string>(['prod', 'hybrid']);
const SECRET_REF_RE = /^(@Microsoft\.KeyVault\(|kv:\/\/|secretsmanager:\/\/|gsm:\/\/|\$\{\{\s*secrets\.)/i;
const TLS_OK_RE = /^1\.[23]$/;

/** Audits an IaC and CI/CD deployment bundle against 6 deterministic cloud platform security controls. */
export function auditDeploymentBundle(bundle: DeploymentBundleSpec): PlatformPreflightReport {
  const t0 = performance.now();
  if (!bundle || typeof bundle !== 'object' || Array.isArray(bundle)) {
    throw new TypeError('DeploymentBundleSpec must be a non-null object');
  }
  if (!VALID_ENVS.has(bundle.environment)) {
    throw new TypeError(`Unsupported environment '${String(bundle.environment)}' (expected dev | staging | prod | hybrid)`);
  }
  if (!VALID_IAC.has(bundle.iacProvider)) {
    throw new TypeError(`Unsupported iacProvider '${String(bundle.iacProvider)}' (expected bicep | terraform | arm | hybrid)`);
  }
  if (!bundle.pipeline || typeof bundle.pipeline !== 'object') {
    throw new TypeError('DeploymentBundleSpec requires a pipeline policy object');
  }
  if (!Array.isArray(bundle.resources)) {
    throw new TypeError('DeploymentBundleSpec.resources must be an array');
  }

  const findings: DeploymentControlFinding[] = [];
  const totalControls = 6;

  if (bundle.resources.length === 0) {
    findings.push({
      controlId: 'resource_inventory_nonempty',
      severity: 'high',
      resource: 'bundle.resources',
      message: 'deployment bundle declares zero cloud/on-prem resources',
      runbookAction: 'Export compiled IaC resources (bicep build / terraform show -json) before running preflight.',
    });
  }

  for (const res of bundle.resources) {
    if (!res || typeof res !== 'object' || typeof res.name !== 'string' || !res.name.trim()) {
      throw new TypeError('Each resource entry must be an object with a non-empty string name');
    }
    const tls = res.tlsMinVersion ?? '';
    if (!TLS_OK_RE.test(tls)) {
      findings.push({
        controlId: 'tls_min_version',
        severity: 'high',
        resource: res.name,
        message: `TLS minimum version '${tls || 'unset'}' is below 1.2`,
        runbookAction: `Set minTlsVersion to '1.2' or '1.3' on '${res.name}' in IaC templates.`,
      });
    }

    if (STRICT_ENVS.has(bundle.environment) && res.publicNetworkAccess === 'Enabled' && !res.privateEndpoint) {
      findings.push({
        controlId: 'network_boundary_exposure',
        severity: 'critical',
        resource: res.name,
        message: `${bundle.environment} resource '${res.name}' exposes publicNetworkAccess without a private endpoint`,
        runbookAction: `Disable publicNetworkAccess and attach Private Link / VNet integration for '${res.name}'.`,
      });
    }

    if (bundle.environment !== 'dev' && res.managedIdentity !== true) {
      findings.push({
        controlId: 'managed_identity_auth',
        severity: 'high',
        resource: res.name,
        message: `resource '${res.name}' lacks system/user-assigned Managed Identity in ${bundle.environment}`,
        runbookAction: `Enable identity.type='SystemAssigned' and assign least-privilege RBAC roles to '${res.name}'.`,
      });
    }

    if (res.secrets && typeof res.secrets === 'object') {
      for (const [k, v] of Object.entries(res.secrets)) {
        if (typeof v === 'string' && v.trim() !== '' && !SECRET_REF_RE.test(v.trim())) {
          findings.push({
            controlId: 'plaintext_secret_leak',
            severity: 'critical',
            resource: `${res.name}.${k}`,
            message: `secret parameter '${k}' on '${res.name}' holds a literal value instead of a vault reference`,
            runbookAction: `Move '${k}' to Key Vault / secret manager and reference via @Microsoft.KeyVault(...) or secrets.*`,
          });
        }
      }
    }
  }

  const p = bundle.pipeline;
  const needProdGates = STRICT_ENVS.has(bundle.environment);
  if (!p.testsEnabled || (needProdGates && (!p.approvalGateRequired || !p.artifactSigned))) {
    findings.push({
      controlId: 'pipeline_delivery_controls',
      severity: 'high',
      resource: `pipeline:${p.ciProvider || 'unknown'}`,
      message: `${bundle.environment} pipeline missing required tests, approval gate, or signed artifact control`,
      runbookAction: 'Enable automated CI tests, manual environment approval gate, and signed artifact provenance in workflow.',
    });
  }

  const failedControls = new Set(findings.map((f) => f.controlId));
  const score = Math.max(0, Math.round(((totalControls - failedControls.size) / totalControls) * 100));
  const runbookSummary = Array.from(new Set(findings.map((f) => f.runbookAction)));
  const elapsedMs = Number((performance.now() - t0).toFixed(3));

  return {
    passed: findings.length === 0,
    score,
    environment: bundle.environment,
    iacProvider: bundle.iacProvider,
    resourcesChecked: bundle.resources.length,
    controlsEvaluated: totalControls,
    findings,
    runbookSummary,
    elapsedMs,
  };
}
