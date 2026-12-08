import type { DlqMessage, NormalizedDlqSnapshot, ParseOptions } from '../types.js';
import {
  asNumber,
  asString,
  computeAgeSeconds,
  extractErrorFromPayload,
  extractMessageTypeFromPayload,
  extractQueueNameFromUrl,
  isRecord,
  parsePayload,
  pickFirstString,
  resolveReferenceNowMs,
} from './utils.js';

function readSqsAttributeValue(
  attributes: Record<string, unknown> | undefined,
  key: string,
): string | undefined {
  if (!attributes) {
    return undefined;
  }
  const entry = attributes[key];
  if (isRecord(entry)) {
    return asString(entry.StringValue ?? entry.stringValue ?? entry.Value ?? entry.value);
  }
  return asString(entry);
}

export function isSqsSnapshot(snapshot: unknown): boolean {
  if (!isRecord(snapshot)) {
    return false;
  }
  return Array.isArray(snapshot.Messages);
}

export function parseSqsSnapshot(
  snapshot: unknown,
  options: ParseOptions = {},
): NormalizedDlqSnapshot {
  if (!isRecord(snapshot) || !Array.isArray(snapshot.Messages)) {
    throw new Error('Invalid SQS DLQ snapshot: expected an object with a "Messages" array.');
  }

  const capturedAt = asString(snapshot.capturedAt);
  const referenceNowMs = resolveReferenceNowMs(capturedAt, options.nowMs);
  const rawQueue = pickFirstString(
    [options.queue, snapshot.queue, snapshot.queueName, snapshot.queueUrl, snapshot.QueueUrl],
    'sqs-dlq',
  );
  const queue = extractQueueNameFromUrl(rawQueue);

  const messages: DlqMessage[] = snapshot.Messages.map((rawItem, index) => {
    const item = isRecord(rawItem) ? rawItem : {};
    const attributes = isRecord(item.Attributes) ? item.Attributes : undefined;
    const messageAttributes = isRecord(item.MessageAttributes)
      ? item.MessageAttributes
      : undefined;

    const id = pickFirstString(
      [item.MessageId, item.messageId, item.id],
      `sqs-msg-${index + 1}`,
    );
    const payload = parsePayload(item.Body ?? item.body ?? item.payload);

    const receiveCount =
      asNumber(
        attributes?.ApproximateReceiveCount ??
          item.ApproximateReceiveCount ??
          item.deliveryCount,
      ) ?? 1;
    const deliveryCount = Math.max(1, Math.round(receiveCount));

    const explicitAge = asNumber(item.ageSeconds);
    const ageSeconds =
      explicitAge !== undefined
        ? Math.max(0, Math.round(explicitAge))
        : computeAgeSeconds(
            attributes?.SentTimestamp ??
              attributes?.ApproximateFirstReceiveTimestamp ??
              item.SentTimestamp,
            referenceNowMs,
          );

    const messageType = pickFirstString(
      [
        readSqsAttributeValue(messageAttributes, 'messageType'),
        readSqsAttributeValue(messageAttributes, 'MessageType'),
        readSqsAttributeValue(messageAttributes, 'type'),
        readSqsAttributeValue(messageAttributes, 'jobName'),
        item.messageType,
        extractMessageTypeFromPayload(payload),
      ],
      'sqs.message',
    );

    const errorMessage = pickFirstString(
      [
        readSqsAttributeValue(messageAttributes, 'errorMessage'),
        readSqsAttributeValue(messageAttributes, 'ErrorMessage'),
        readSqsAttributeValue(messageAttributes, 'error'),
        readSqsAttributeValue(messageAttributes, 'failureReason'),
        item.errorMessage,
        extractErrorFromPayload(payload),
      ],
      typeof payload === 'string' && payload.trim().startsWith('{')
        ? 'Malformed JSON payload in SQS body'
        : 'SQS message moved to dead-letter queue',
    );

    const msgQueue = pickFirstString(
      [
        readSqsAttributeValue(messageAttributes, 'sourceQueue'),
        item.queue,
        queue,
      ],
      queue,
    );

    return {
      id,
      broker: 'sqs',
      queue: extractQueueNameFromUrl(msgQueue),
      messageType,
      errorMessage,
      deliveryCount,
      ageSeconds,
      payload,
    };
  });

  return {
    broker: 'sqs',
    queue,
    ...(capturedAt ? { capturedAt } : {}),
    messages,
  };
}
