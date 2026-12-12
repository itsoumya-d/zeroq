interface Message {
    id: string;
    topic: string;
    payload: any;
    timestamp: number;
    seq: number;
    priority?: number;
    ttl?: number;
    expiresAt?: number;
    replyTo?: string;
    retryCount: number;
    dlqReason?: string;
    originalTopic?: string;
    failedAt?: number;
}
interface Subscription {
    topic: string;
    unsubscribe: () => void;
}
interface Consumer {
    queue: string;
    unsubscribe: () => void;
}
interface ZeroQOptions {
    /** WebSocket URL of the Go discovery/signaling server. Default 'ws://localhost:8080'. */
    discoveryUrl?: string;
    /** Signaling room joined by this instance. Peers must share it to see each other. Default 'default-topic'. */
    topicId?: string;
    /** Commercial licence key (see LICENSE / COMMERCIAL_LICENSE.md). */
    licenseKey?: string;
    /** Suppress the commercial-use notice during evaluation. */
    allowEval?: boolean;
    /** Maximum retry attempts before routing message to Dead Letter Queue. Default 3. */
    maxRetries?: number;
    /** Topic suffix for routed Dead Letter Queue messages. Default '.dlq'. */
    dlqSuffix?: string;
}

declare class ZeroQ {
    private discoveryClient;
    private peerMesh;
    private persistence;
    private broker;
    private discoveryUrl;
    private topicId;
    constructor(options?: ZeroQOptions);
    private init;
    createTopic(topic: string): Promise<void>;
    publish(topic: string, message: any, options?: {
        priority?: number;
        ttl?: number;
    }): Promise<void>;
    subscribe(topic: string, handler: (msg: Message) => void): Promise<Subscription>;
    createQueue(queue: string): Promise<void>;
    enqueue(queue: string, message: any, options?: {
        priority?: number;
        delay?: number;
        ttl?: number;
    }): Promise<void>;
    consume(queue: string, handler: (msg: Message, ack: () => void, nack: () => void) => void): Promise<Consumer>;
    request(topic: string, message: any, timeoutMs?: number): Promise<any>;
    reply(topic: string, handler: (msg: Message) => any): Promise<void>;
    disconnect(): void;
}

interface RubricCheck {
    id: string;
    name: string;
    description: string;
    weight: number;
    mechanical: boolean;
}
interface Rubric {
    name: string;
    version: number;
    passing_threshold: number;
    checks: RubricCheck[];
}
interface VerificationViolation {
    check_id: string;
    name: string;
    weight: number;
    mechanical: boolean;
    reason: string;
}
interface VerificationResult {
    score: number;
    passing_threshold: number;
    passed: boolean;
    violations: VerificationViolation[];
}
interface RepairRoundLog {
    round: number;
    timestamp: number;
    score: number;
    status: 'passed' | 'repaired' | 'unresolved_non_mechanical';
    repairs?: string[];
    non_mechanical_violations?: VerificationViolation[];
}
interface RepairResult {
    rounds: number;
    initial_score: number;
    final_score: number;
    passed: boolean;
    message: Partial<Message>;
    rounds_log: RepairRoundLog[];
    unresolved: VerificationViolation[];
}
declare const DEFAULT_RUBRIC: Rubric;
declare function verifyEnvelope(msg: Partial<Message>, rubric?: Rubric): VerificationResult;
declare function repairEnvelope(msg: Partial<Message>, rubric?: Rubric, maxRounds?: number): RepairResult;

interface MedallionStreamOptions {
    businessKeyField: string;
    timestampField?: string;
    partitionStrategy?: 'daily' | 'hourly';
    requiredFields?: string[];
}
interface BronzeRecord<T = unknown> {
    _ingested_at: number;
    _partition_key: string;
    _raw_payload: T;
    _message_id: string;
    _topic: string;
}
interface SilverRecord<T = Record<string, unknown>> {
    _record_id: string;
    _business_key: string;
    _partition_key: string;
    _processed_at: number;
    data: T;
}
interface Scd2DimensionRecord<T = Record<string, unknown>> {
    _surrogate_key: string;
    _business_key: string;
    _effective_from: string;
    _effective_to: string | null;
    _is_current: boolean;
    _version: number;
    _state_hash: string;
    data: T;
}
interface QuarantineRecord {
    message_id: string;
    reason: string;
    timestamp: number;
    raw_payload?: unknown;
}
interface MedallionBatchResult<T = Record<string, unknown>> {
    bronze_count: number;
    silver_records: SilverRecord<T>[];
    gold_scd2_records: Scd2DimensionRecord<T>[];
    quarantine_records: QuarantineRecord[];
}
declare function processMedallionStream<T extends Record<string, unknown> = Record<string, unknown>>(messages: Message[], options: MedallionStreamOptions, existingDimensions?: Scd2DimensionRecord<T>[]): MedallionBatchResult<T>;

interface NumericBounds {
    min?: number;
    max?: number;
}
interface CompactionOptions extends MedallionStreamOptions {
    watermarkMs?: number;
    maxLateMs?: number;
    numericBounds?: Record<string, NumericBounds>;
}
interface CompactionCheckpoint<T extends Record<string, unknown> = Record<string, unknown>> {
    seenMessageIds: string[];
    highWatermarkMs: number;
    goldDimensions: Scd2DimensionRecord<T>[];
}
interface RejectedRecord extends QuarantineRecord {
    stage: 'dedup' | 'watermark' | 'schema' | 'bounds';
}
interface CompactionResult<T extends Record<string, unknown> = Record<string, unknown>> {
    rowsIn: number;
    rowsOut: number;
    rowsRejected: number;
    duplicatesDropped: number;
    watermarkRejected: number;
    schemaQuarantined: number;
    conservationOk: boolean;
    elapsedMs: number;
    highWatermarkMs: number;
    partitions: Record<string, SilverRecord<T>[]>;
    goldDimensions: Scd2DimensionRecord<T>[];
    rejected: RejectedRecord[];
    checkpoint: CompactionCheckpoint<T>;
}
declare function compactMedallionBatch<T extends Record<string, unknown> = Record<string, unknown>>(messages: Message[], options: CompactionOptions, checkpoint?: CompactionCheckpoint<T>): CompactionResult<T>;

type ModelStage = 'candidate' | 'staging' | 'production' | 'archived';
interface DatasetVersionRef {
    datasetId: string;
    snapshotHash: string;
    rowCount: number;
}
interface ExperimentMetrics {
    accuracy: number;
    p95LatencyMs: number;
    maxGroupDisparity: number;
}
interface ExperimentRun {
    runId: string;
    modelName: string;
    dataset: DatasetVersionRef;
    params: Record<string, string | number | boolean>;
    metrics: ExperimentMetrics;
    artifactDigest: string;
}
interface PromotionPolicy {
    minAccuracy: number;
    maxP95LatencyMs: number;
    maxDisparity: number;
    maxPsiDrift: number;
}
interface RegistryEntry {
    modelName: string;
    version: number;
    stage: ModelStage;
    run: ExperimentRun;
    promotedAtMs: number;
}
interface DriftObservation {
    psiScore: number;
    observedAccuracy: number;
    observedP95LatencyMs: number;
}
interface RetrainingTriggerDecision {
    shouldRetrain: boolean;
    reasons: string[];
    severity: 'none' | 'warning' | 'critical';
    auditHash: string;
}
interface SuiteEvaluationSummary {
    total: number;
    promotedCount: number;
    passRate: number;
    decisions: boolean[];
    suiteDigest: string;
}
declare class MlopsRegistryError extends Error {
    readonly code: string;
    constructor(code: string, message: string);
}
declare class ModelLineageRegistry {
    private readonly policy;
    private readonly entries;
    constructor(policy: PromotionPolicy);
    registerExperiment(run: ExperimentRun): RegistryEntry;
    getEntry(modelName: string, version: number): RegistryEntry;
    promoteModel(modelName: string, version: number, targetStage: 'staging' | 'production', nowMs?: number): RegistryEntry;
    evaluateDriftAndTrigger(modelName: string, observation: DriftObservation, triggerSink?: (payload: {
        modelName: string;
        version: number;
        reasons: string[];
        auditHash: string;
    }) => void): RetrainingTriggerDecision;
}
declare function evaluateModelSuite(runs: ExperimentRun[], policy: PromotionPolicy): SuiteEvaluationSummary;

type EnvironmentTarget = 'dev' | 'staging' | 'prod' | 'hybrid';
type IacProvider = 'bicep' | 'terraform' | 'arm' | 'hybrid';
interface PipelinePolicySpec {
    ciProvider: string;
    testsEnabled: boolean;
    approvalGateRequired: boolean;
    artifactSigned: boolean;
}
interface CloudResourceSpec {
    name: string;
    kind: string;
    tlsMinVersion?: string;
    publicNetworkAccess?: 'Enabled' | 'Disabled';
    privateEndpoint?: boolean;
    managedIdentity?: boolean;
    secrets?: Record<string, string>;
}
interface DeploymentBundleSpec {
    environment: EnvironmentTarget;
    iacProvider: IacProvider;
    pipeline: PipelinePolicySpec;
    resources: CloudResourceSpec[];
}
interface DeploymentControlFinding {
    controlId: 'resource_inventory_nonempty' | 'tls_min_version' | 'network_boundary_exposure' | 'managed_identity_auth' | 'plaintext_secret_leak' | 'pipeline_delivery_controls';
    severity: 'critical' | 'high' | 'medium';
    resource: string;
    message: string;
    runbookAction: string;
}
interface PlatformPreflightReport {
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
/** Audits an IaC and CI/CD deployment bundle against 6 deterministic cloud platform security controls. */
declare function auditDeploymentBundle(bundle: DeploymentBundleSpec): PlatformPreflightReport;

/** Supported infrastructure and service stack layers for Plan-Build-Run release verification. */
type StackLayer = 'os' | 'network' | 'database' | 'security' | 'app';
interface ReleaseStepSpec {
    id: string;
    layer: StackLayer;
    name: string;
    maxLatencyMs: number;
}
interface ProbeOutcome {
    ok: boolean;
    latencyMs?: number;
    detail?: string;
}
type ReleaseProbeFn = () => ProbeOutcome | Promise<ProbeOutcome>;
interface ControlledReleaseSpec {
    releaseId: string;
    timeoutMs?: number;
    steps: ReleaseStepSpec[];
}
interface StepDiagnosticResult {
    id: string;
    layer: StackLayer;
    name: string;
    status: 'passed' | 'failed';
    latencyMs: number;
    reason: string;
}
interface ControlledReleaseReport {
    releaseId: string;
    passed: boolean;
    rollbackRecommended: boolean;
    stepsIn: number;
    stepsPassed: number;
    stepsFailed: number;
    conservationOk: boolean;
    elapsedMs: number;
    results: StepDiagnosticResult[];
}
/** Raised when a release manifest or step contract is empty or malformed. */
declare class ControlledReleaseError extends Error {
    constructor(message: string);
}
/**
 * Execute Plan-Build-Run diagnostics across OS, network, database, security, and app layers.
 * Isolates dependency errors and probe timeouts so all layers report in a single pass.
 */
declare function verifyControlledRelease(spec: ControlledReleaseSpec, probes?: Record<string, ReleaseProbeFn>): Promise<ControlledReleaseReport>;

export { type BronzeRecord, type CloudResourceSpec, type CompactionCheckpoint, type CompactionOptions, type CompactionResult, type Consumer, ControlledReleaseError, type ControlledReleaseReport, type ControlledReleaseSpec, DEFAULT_RUBRIC, type DatasetVersionRef, type DeploymentBundleSpec, type DeploymentControlFinding, type DriftObservation, type EnvironmentTarget, type ExperimentMetrics, type ExperimentRun, type IacProvider, type MedallionBatchResult, type MedallionStreamOptions, type Message, MlopsRegistryError, ModelLineageRegistry, type ModelStage, type NumericBounds, type PipelinePolicySpec, type PlatformPreflightReport, type ProbeOutcome, type PromotionPolicy, type QuarantineRecord, type RegistryEntry, type RejectedRecord, type ReleaseProbeFn, type ReleaseStepSpec, type RepairResult, type RepairRoundLog, type RetrainingTriggerDecision, type Rubric, type RubricCheck, type Scd2DimensionRecord, type SilverRecord, type StackLayer, type StepDiagnosticResult, type Subscription, type SuiteEvaluationSummary, type VerificationResult, type VerificationViolation, ZeroQ, type ZeroQOptions, auditDeploymentBundle, compactMedallionBatch, evaluateModelSuite, processMedallionStream, repairEnvelope, verifyControlledRelease, verifyEnvelope };
