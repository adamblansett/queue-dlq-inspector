import type { DlqMessage, NormalizedDlqSnapshot, ParseOptions } from '../types.js';
import {
  asNumber,
  asString,
  computeAgeSeconds,
  extractErrorFromPayload,
  extractMessageTypeFromPayload,
  isRecord,
  parsePayload,
  pickFirstString,
  resolveReferenceNowMs,
} from './utils.js';

interface RabbitDeathSummary {
  totalCount: number;
  firstReason?: string;
  firstQueue?: string;
  earliestTime?: unknown;
}

function summarizeXDeath(xDeath: unknown): RabbitDeathSummary {
  if (!Array.isArray(xDeath) || xDeath.length === 0) {
    return { totalCount: 0 };
  }

  let totalCount = 0;
  let firstReason: string | undefined;
  let firstQueue: string | undefined;
  let earliestTime: unknown;

  for (const entry of xDeath) {
    if (!isRecord(entry)) {
      continue;
    }
    const count = asNumber(entry.count);
    if (count !== undefined && count > 0) {
      totalCount += Math.round(count);
    }
    if (firstReason === undefined) {
      firstReason = asString(entry.reason);
    }
    if (firstQueue === undefined) {
      firstQueue = asString(entry.queue);
    }
    if (earliestTime === undefined && entry.time !== undefined) {
      earliestTime = entry.time;
    }
  }

  return { totalCount, firstReason, firstQueue, earliestTime };
}

export function isRabbitMqSnapshot(snapshot: unknown): boolean {
  if (Array.isArray(snapshot)) {
    return snapshot.some(
      (item) =>
        isRecord(item) &&
        (isRecord(item.properties) ||
          'routing_key' in item ||
          'redelivered' in item),
    );
  }
  if (!isRecord(snapshot)) {
    return false;
  }
  const broker = asString(snapshot.broker)?.toLowerCase();
  if (broker === 'rabbitmq' || broker === 'amqp') {
    return true;
  }
  const list = Array.isArray(snapshot.messages) ? snapshot.messages : undefined;
  if (!list) {
    return false;
  }
  return list.some(
    (item) =>
      isRecord(item) &&
      (isRecord(item.properties) ||
        'routing_key' in item ||
        'redelivered' in item),
  );
}

export function parseRabbitMqSnapshot(
  snapshot: unknown,
  options: ParseOptions = {},
): NormalizedDlqSnapshot {
  let rawMessages: unknown[];
  let capturedAt: string | undefined;
  let topQueue: string | undefined;

  if (Array.isArray(snapshot)) {
    rawMessages = snapshot;
  } else if (isRecord(snapshot) && Array.isArray(snapshot.messages)) {
    rawMessages = snapshot.messages;
    capturedAt = asString(snapshot.capturedAt);
    topQueue = asString(snapshot.queue ?? snapshot.queueName);
  } else {
    throw new Error(
      'Invalid RabbitMQ DLQ snapshot: expected an array of messages or an object with a "messages" array.',
    );
  }

  const referenceNowMs = resolveReferenceNowMs(capturedAt, options.nowMs);
  const defaultQueue = options.queue ?? topQueue ?? 'rabbitmq-dlq';

  const messages: DlqMessage[] = rawMessages.map((rawItem, index) => {
    const item = isRecord(rawItem) ? rawItem : {};
    const properties = isRecord(item.properties) ? item.properties : {};
    const headers = isRecord(properties.headers) ? properties.headers : {};
    const death = summarizeXDeath(headers['x-death']);

    const id = pickFirstString(
      [
        properties.message_id,
        properties.messageId,
        headers['x-message-id'],
        item.id,
      ],
      `rmq-msg-${index + 1}`,
    );

    const payload = parsePayload(item.payload ?? item.body ?? item.content);

    const headerDeliveryCount = asNumber(
      headers['x-delivery-count'] ?? headers['x-retry-count'] ?? item.deliveryCount,
    );
    const deliveryCount = Math.max(
      1,
      Math.round(
        death.totalCount > 0
          ? death.totalCount
          : headerDeliveryCount ?? (item.redelivered === true ? 2 : 1),
      ),
    );

    const explicitAge = asNumber(item.ageSeconds);
    const ageSeconds =
      explicitAge !== undefined
        ? Math.max(0, Math.round(explicitAge))
        : computeAgeSeconds(
            properties.timestamp ?? headers['x-first-death-time'] ?? death.earliestTime,
            referenceNowMs,
          );

    const messageType = pickFirstString(
      [
        properties.type,
        headers['x-message-type'],
        headers['x-job-name'],
        item.messageType,
        extractMessageTypeFromPayload(payload),
        item.routing_key,
      ],
      'rabbitmq.message',
    );

    const errorMessage = pickFirstString(
      [
        headers['x-exception-message'],
        headers['x-error-message'],
        headers['x-error'],
        headers.error,
        headers['x-first-death-reason'],
        item.errorMessage,
        extractErrorFromPayload(payload),
        death.firstReason,
      ],
      typeof payload === 'string' && payload.trim().startsWith('{')
        ? 'Malformed JSON payload in RabbitMQ message'
        : 'RabbitMQ message dead-lettered',
    );

    const msgQueue = pickFirstString(
      [
        headers['x-first-death-queue'],
        death.firstQueue,
        item.queue,
        defaultQueue,
      ],
      defaultQueue,
    );

    return {
      id,
      broker: 'rabbitmq',
      queue: msgQueue,
      messageType,
      errorMessage,
      deliveryCount,
      ageSeconds,
      payload,
    };
  });

  const resolvedQueue =
    options.queue ?? topQueue ?? messages[0]?.queue ?? defaultQueue;

  return {
    broker: 'rabbitmq',
    queue: resolvedQueue,
    ...(capturedAt ? { capturedAt } : {}),
    messages,
  };
}
