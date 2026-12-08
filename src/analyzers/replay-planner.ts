import { parseDlqSnapshot } from '../parsers/index.js';
import { isRecord } from '../parsers/utils.js';
import type {
  DlqMessage,
  ReplayBatch,
  ReplayPlan,
  ReplayPlanOptions,
} from '../types.js';
import { hashSignature } from './error-signature.js';
import { classifyPoisonMessage } from './inspector.js';

function stableSerialize(value: unknown): string {
  if (value === null || value === undefined) {
    return 'null';
  }
  if (typeof value !== 'object') {
    return JSON.stringify(value);
  }
  if (Array.isArray(value)) {
    return `[${value.map(stableSerialize).join(',')}]`;
  }
  if (isRecord(value)) {
    const keys = Object.keys(value).sort();
    const pairs = keys.map(
      (key) => `${JSON.stringify(key)}:${stableSerialize(value[key])}`,
    );
    return `{${pairs.join(',')}}`;
  }
  return String(value);
}

function computePayloadFingerprint(message: DlqMessage): string {
  if (message.payload === null) {
    return hashSignature(`${message.messageType}::id::${message.id}`);
  }
  return hashSignature(
    `${message.messageType}::${stableSerialize(message.payload)}`,
  );
}

export function planSafeReplay(
  snapshotInput: unknown,
  options: ReplayPlanOptions = {},
): ReplayPlan {
  const ratePerSec = options.ratePerSec ?? 50;
  if (!Number.isFinite(ratePerSec) || ratePerSec <= 0) {
    throw new Error('ratePerSec must be a positive number.');
  }

  const batchSize =
    options.batchSize ?? Math.min(Math.max(1, Math.round(ratePerSec)), 100);
  if (!Number.isFinite(batchSize) || batchSize < 1) {
    throw new Error('batchSize must be at least 1.');
  }

  const excludePoison = options.excludePoison ?? true;
  const dedupe = options.dedupe ?? true;
  const highDeliveryThreshold = options.highDeliveryThreshold ?? 5;
  const maxMessages = options.maxMessages;

  const snapshot = parseDlqSnapshot(snapshotInput, { nowMs: options.nowMs });

  const quarantinedIds: string[] = [];
  const dedupedIds: string[] = [];
  const replayableIds: string[] = [];
  const seenFingerprints = new Set<string>();

  for (const message of snapshot.messages) {
    const assessment = classifyPoisonMessage(message, highDeliveryThreshold);

    if (excludePoison && assessment.isPoison) {
      quarantinedIds.push(message.id);
      continue;
    }

    if (dedupe) {
      const fingerprint = computePayloadFingerprint(message);
      if (seenFingerprints.has(fingerprint)) {
        dedupedIds.push(message.id);
        continue;
      }
      seenFingerprints.add(fingerprint);
    }

    if (maxMessages !== undefined && replayableIds.length >= maxMessages) {
      continue;
    }

    replayableIds.push(message.id);
  }

  const delayMs = Math.max(1, Math.round((batchSize / ratePerSec) * 1000));
  const batches: ReplayBatch[] = [];

  for (let i = 0; i < replayableIds.length; i += batchSize) {
    const slice = replayableIds.slice(i, i + batchSize);
    const batchNumber = batches.length + 1;
    batches.push({
      batchNumber,
      messageIds: slice,
      delayBeforeMs: batchNumber === 1 ? 0 : delayMs,
    });
  }

  const estimatedDurationSeconds =
    replayableIds.length === 0
      ? 0
      : Number((replayableIds.length / ratePerSec).toFixed(2));

  return {
    broker: snapshot.broker,
    queue: snapshot.queue,
    totalInputMessages: snapshot.messages.length,
    batchSize,
    ratePerSec,
    delayMs,
    excludePoison,
    estimatedDurationSeconds,
    quarantinedIds,
    replayableIds,
    dedupedIds,
    batches,
  };
}

export function formatReplayPlanMarkdown(plan: ReplayPlan): string {
  const lines: string[] = [
    `# Safe Replay Plan — \`${plan.queue}\` (${plan.broker})`,
    '',
    `- **Input Messages:** ${plan.totalInputMessages}`,
    `- **Replayable:** ${plan.replayableIds.length}`,
    `- **Quarantined (Poison):** ${plan.quarantinedIds.length}`,
    `- **Deduplicated:** ${plan.dedupedIds.length}`,
    `- **Rate Cap:** ${plan.ratePerSec} msg/sec (batchSize=${plan.batchSize}, delayMs=${plan.delayMs}ms)`,
    `- **Exclude Poison:** ${plan.excludePoison ? 'yes' : 'no'}`,
    `- **Estimated Duration:** ${plan.estimatedDurationSeconds}s across ${plan.batches.length} batch(es)`,
  ];

  if (plan.quarantinedIds.length > 0) {
    lines.push('', `**Quarantined IDs:** ${plan.quarantinedIds.map((id) => `\`${id}\``).join(', ')}`);
  }
  if (plan.dedupedIds.length > 0) {
    lines.push('', `**Deduplicated IDs:** ${plan.dedupedIds.map((id) => `\`${id}\``).join(', ')}`);
  }

  return lines.join('\n');
}
