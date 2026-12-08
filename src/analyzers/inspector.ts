import { parseDlqSnapshot } from '../parsers/index.js';
import type {
  AgeBuckets,
  DlqInspectionReport,
  DlqMessage,
  ErrorCluster,
  InspectOptions,
  PoisonAssessment,
  PoisonReason,
} from '../types.js';
import { hashSignature, normalizeErrorSignature } from './error-signature.js';

const DESERIALIZATION_REGEX =
  /\b(?:json\.parse|jsonexception|syntaxerror|unexpected token|malformed json|deserializ|unmarshal|invalid utf-8|protobuf|avro)\b/i;

const DETERMINISTIC_PATTERN_REGEX =
  /\b(?:validationerror|schemaerror|schema mismatch|missing required|typeerror|invalidargument|invalid argument|constraintviolation|invalid payload|unprocessable)\b/i;

const HTTP_4XX_REGEX =
  /\b(?:http\s*)?(?:400|401|403|404|405|409|410|415|422)\b(?:\s*(?:bad request|unauthorized|forbidden|not found|conflict|gone|unprocessable))?/i;

const MISSING_ENTITY_REGEX =
  /\b(?:modelnotfound|entitynotfound|notfoundexception|does not exist|not found|foreign key constraint|unknown user|unknown customer|no such record)\b/i;

export function classifyPoisonMessage(
  message: DlqMessage,
  highDeliveryThreshold = 5,
): PoisonAssessment {
  const reasons: PoisonReason[] = [];
  const text = message.errorMessage;

  const isRawJsonFailure =
    typeof message.payload === 'string' &&
    (message.payload.trim().startsWith('{') ||
      message.payload.trim().startsWith('['));

  if (DESERIALIZATION_REGEX.test(text) || isRawJsonFailure) {
    reasons.push('deserialization-error');
  }
  if (DETERMINISTIC_PATTERN_REGEX.test(text)) {
    reasons.push('deterministic-error-pattern');
  }
  if (HTTP_4XX_REGEX.test(text)) {
    reasons.push('http-4xx');
  }
  if (MISSING_ENTITY_REGEX.test(text)) {
    reasons.push('missing-entity');
  }
  if (message.deliveryCount >= highDeliveryThreshold) {
    reasons.push('high-delivery-count');
  }

  const signature = normalizeErrorSignature(text);
  const signatureHash = hashSignature(`${message.messageType}::${signature}`);

  return {
    messageId: message.id,
    isPoison: reasons.length > 0,
    reasons,
    signatureHash,
    signature,
    deliveryCount: message.deliveryCount,
  };
}

function computeAgeBuckets(messages: readonly DlqMessage[]): AgeBuckets {
  const buckets: AgeBuckets = {
    under5m: 0,
    from5mTo1h: 0,
    from1hTo24h: 0,
    over24h: 0,
  };

  for (const msg of messages) {
    if (msg.ageSeconds < 300) {
      buckets.under5m += 1;
    } else if (msg.ageSeconds < 3600) {
      buckets.from5mTo1h += 1;
    } else if (msg.ageSeconds < 86400) {
      buckets.from1hTo24h += 1;
    } else {
      buckets.over24h += 1;
    }
  }

  return buckets;
}

function computePoisonRiskScore(
  messages: readonly DlqMessage[],
  assessments: readonly PoisonAssessment[],
  clusters: readonly ErrorCluster[],
): number {
  if (messages.length === 0) {
    return 0;
  }

  const poisonCount = assessments.filter((a) => a.isPoison).length;
  const poisonRatio = poisonCount / messages.length;

  const avgDelivery =
    messages.reduce((sum, msg) => sum + msg.deliveryCount, 0) / messages.length;
  const deliveryPressure = Math.min(1, Math.max(0, (avgDelivery - 1) / 9));

  const largestPoisonCluster = clusters.reduce(
    (max, cluster) =>
      cluster.isPoisonCluster ? Math.max(max, cluster.poisonCount) : max,
    0,
  );
  const concentrationRatio = largestPoisonCluster / messages.length;

  const rawScore =
    poisonRatio * 65 + deliveryPressure * 20 + concentrationRatio * 15;

  return Math.min(100, Math.max(0, Number(rawScore.toFixed(1))));
}

interface ClusterAccumulator {
  signatureHash: string;
  signature: string;
  messageType: string;
  count: number;
  poisonCount: number;
  reasons: Set<PoisonReason>;
  maxDeliveryCount: number;
  totalAgeSeconds: number;
  sampleMessageIds: string[];
  sampleErrorMessage: string;
}

export function inspectDlq(
  snapshotInput: unknown,
  options: InspectOptions = {},
): DlqInspectionReport {
  const snapshot = parseDlqSnapshot(snapshotInput, { nowMs: options.nowMs });
  const threshold = options.highDeliveryThreshold ?? 5;

  const poisonMessages: PoisonAssessment[] = [];
  const clusterMap = new Map<string, ClusterAccumulator>();

  for (const message of snapshot.messages) {
    const assessment = classifyPoisonMessage(message, threshold);
    poisonMessages.push(assessment);

    const existing = clusterMap.get(assessment.signatureHash);
    if (existing) {
      existing.count += 1;
      if (assessment.isPoison) {
        existing.poisonCount += 1;
      }
      for (const reason of assessment.reasons) {
        existing.reasons.add(reason);
      }
      existing.maxDeliveryCount = Math.max(
        existing.maxDeliveryCount,
        message.deliveryCount,
      );
      existing.totalAgeSeconds += message.ageSeconds;
      if (existing.sampleMessageIds.length < 5) {
        existing.sampleMessageIds.push(message.id);
      }
    } else {
      clusterMap.set(assessment.signatureHash, {
        signatureHash: assessment.signatureHash,
        signature: assessment.signature,
        messageType: message.messageType,
        count: 1,
        poisonCount: assessment.isPoison ? 1 : 0,
        reasons: new Set(assessment.reasons),
        maxDeliveryCount: message.deliveryCount,
        totalAgeSeconds: message.ageSeconds,
        sampleMessageIds: [message.id],
        sampleErrorMessage: message.errorMessage,
      });
    }
  }

  const clusters: ErrorCluster[] = Array.from(clusterMap.values())
    .map((acc) => ({
      signatureHash: acc.signatureHash,
      signature: acc.signature,
      messageType: acc.messageType,
      count: acc.count,
      poisonCount: acc.poisonCount,
      isPoisonCluster: acc.poisonCount > 0,
      reasons: Array.from(acc.reasons).sort(),
      maxDeliveryCount: acc.maxDeliveryCount,
      avgAgeSeconds: Math.round(acc.totalAgeSeconds / acc.count),
      sampleMessageIds: acc.sampleMessageIds,
      sampleErrorMessage: acc.sampleErrorMessage,
    }))
    .sort((a, b) => {
      if (b.count !== a.count) {
        return b.count - a.count;
      }
      if (b.poisonCount !== a.poisonCount) {
        return b.poisonCount - a.poisonCount;
      }
      return a.signatureHash.localeCompare(b.signatureHash);
    });

  const poisonMessageCount = poisonMessages.filter((p) => p.isPoison).length;
  const ageBuckets = computeAgeBuckets(snapshot.messages);
  const poisonRiskScore = computePoisonRiskScore(
    snapshot.messages,
    poisonMessages,
    clusters,
  );

  return {
    broker: snapshot.broker,
    queue: snapshot.queue,
    ...(snapshot.capturedAt ? { capturedAt: snapshot.capturedAt } : {}),
    totalMessages: snapshot.messages.length,
    poisonMessageCount,
    transientMessageCount: snapshot.messages.length - poisonMessageCount,
    poisonRiskScore,
    ageBuckets,
    clusters,
    poisonMessages,
  };
}

export function formatInspectionMarkdown(report: DlqInspectionReport): string {
  const lines: string[] = [
    `# DLQ Inspection Report — \`${report.queue}\` (${report.broker})`,
    '',
    `- **Total Messages:** ${report.totalMessages}`,
    `- **Poison Messages:** ${report.poisonMessageCount}`,
    `- **Transient Messages:** ${report.transientMessageCount}`,
    `- **Poison Risk Score:** ${report.poisonRiskScore}/100`,
    `- **Age Buckets:** <5m: ${report.ageBuckets.under5m} | 5m-1h: ${report.ageBuckets.from5mTo1h} | 1h-24h: ${report.ageBuckets.from1hTo24h} | >24h: ${report.ageBuckets.over24h}`,
    '',
    '## Error Signature Clusters',
    '',
  ];

  if (report.clusters.length === 0) {
    lines.push('_No messages in snapshot._');
  } else {
    lines.push(
      '| Hash | Type | Count | Poison | Max Deliveries | Avg Age (s) | Normalized Signature |',
    );
    lines.push(
      '| --- | --- | ---: | ---: | ---: | ---: | --- |',
    );
    for (const cluster of report.clusters) {
      const safeSig = cluster.signature.replace(/\|/g, '\\|');
      lines.push(
        `| \`${cluster.signatureHash}\` | \`${cluster.messageType}\` | ${cluster.count} | ${cluster.poisonCount} | ${cluster.maxDeliveryCount} | ${cluster.avgAgeSeconds} | ${safeSig} |`,
      );
    }
  }

  return lines.join('\n');
}

function escapeCsvCell(value: string | number | boolean): string {
  const str = String(value);
  if (/[",\r\n]/.test(str)) {
    return `"${str.replace(/"/g, '""')}"`;
  }
  return str;
}

export function formatInspectionCsv(report: DlqInspectionReport): string {
  const headers = [
    'broker',
    'queue',
    'signature_hash',
    'message_type',
    'count',
    'poison_count',
    'is_poison_cluster',
    'reasons',
    'max_delivery_count',
    'avg_age_seconds',
    'signature',
    'sample_error_message',
  ];

  const rows: string[] = [headers.join(',')];

  for (const cluster of report.clusters) {
    rows.push(
      [
        report.broker,
        report.queue,
        cluster.signatureHash,
        cluster.messageType,
        cluster.count,
        cluster.poisonCount,
        cluster.isPoisonCluster,
        cluster.reasons.join(';'),
        cluster.maxDeliveryCount,
        cluster.avgAgeSeconds,
        cluster.signature,
        cluster.sampleErrorMessage,
      ]
        .map(escapeCsvCell)
        .join(','),
    );
  }

  return rows.join('\n');
}
