export type BrokerType = 'sqs' | 'rabbitmq' | 'redis-streams' | 'kafka';

export interface DlqMessage {
  id: string;
  broker: BrokerType;
  queue: string;
  messageType: string;
  errorMessage: string;
  deliveryCount: number;
  ageSeconds: number;
  payload: Record<string, unknown> | string | null;
}

export interface NormalizedDlqSnapshot {
  broker: BrokerType;
  queue: string;
  capturedAt?: string;
  messages: DlqMessage[];
}

export interface ParseOptions {
  broker?: BrokerType;
  queue?: string;
  nowMs?: number;
}

export type PoisonReason =
  | 'deterministic-error-pattern'
  | 'http-4xx'
  | 'missing-entity'
  | 'deserialization-error'
  | 'high-delivery-count';

export interface PoisonAssessment {
  messageId: string;
  isPoison: boolean;
  reasons: PoisonReason[];
  signatureHash: string;
  signature: string;
  deliveryCount: number;
}

export interface ErrorCluster {
  signatureHash: string;
  signature: string;
  messageType: string;
  count: number;
  poisonCount: number;
  isPoisonCluster: boolean;
  reasons: PoisonReason[];
  maxDeliveryCount: number;
  avgAgeSeconds: number;
  sampleMessageIds: string[];
  sampleErrorMessage: string;
}

export interface AgeBuckets {
  under5m: number;
  from5mTo1h: number;
  from1hTo24h: number;
  over24h: number;
}

export interface InspectOptions {
  highDeliveryThreshold?: number;
  nowMs?: number;
}

export interface DlqInspectionReport {
  broker: BrokerType;
  queue: string;
  capturedAt?: string;
  totalMessages: number;
  poisonMessageCount: number;
  transientMessageCount: number;
  poisonRiskScore: number;
  ageBuckets: AgeBuckets;
  clusters: ErrorCluster[];
  poisonMessages: PoisonAssessment[];
}

export interface ReplayPlanOptions {
  ratePerSec?: number;
  batchSize?: number;
  excludePoison?: boolean;
  dedupe?: boolean;
  maxMessages?: number;
  highDeliveryThreshold?: number;
  nowMs?: number;
}

export interface ReplayBatch {
  batchNumber: number;
  messageIds: string[];
  delayBeforeMs: number;
}

export interface ReplayPlan {
  broker: BrokerType;
  queue: string;
  totalInputMessages: number;
  batchSize: number;
  ratePerSec: number;
  delayMs: number;
  excludePoison: boolean;
  estimatedDurationSeconds: number;
  quarantinedIds: string[];
  replayableIds: string[];
  dedupedIds: string[];
  batches: ReplayBatch[];
}

export type RetryStrategy = 'fixed' | 'exponential-jitter' | 'circuit-breaker';

export interface RetryStormOptions {
  concurrency: number;
  errorRate: number;
  retries: number;
  strategy: RetryStrategy;
  seed?: number;
  ticks?: number;
  baseDelayTicks?: number;
  circuitFailureThreshold?: number;
  circuitCooldownTicks?: number;
}

export interface RetryStormResult {
  strategy: RetryStrategy;
  seed: number;
  concurrency: number;
  errorRate: number;
  retries: number;
  ticksSimulated: number;
  initialJobs: number;
  totalAttempts: number;
  succeededJobs: number;
  deadLetteredJobs: number;
  circuitShortCircuited: number;
  amplificationFactor: number;
  peakQueueDepth: number;
  duplicateDeliveriesWithoutIdempotency: number;
}

export type OutputFormat = 'json' | 'markdown' | 'csv';

export interface CliIo {
  stdout: (text: string) => void;
  stderr: (text: string) => void;
  readFile: (filePath: string) => string;
}
