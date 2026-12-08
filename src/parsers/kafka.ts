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

function normalizeKafkaHeaders(rawHeaders: unknown): Record<string, unknown> {
  const normalized: Record<string, unknown> = {};

  if (isRecord(rawHeaders)) {
    for (const [key, value] of Object.entries(rawHeaders)) {
      normalized[key.toLowerCase()] = value;
    }
    return normalized;
  }

  if (Array.isArray(rawHeaders)) {
    for (const entry of rawHeaders) {
      if (isRecord(entry)) {
        const key = asString(entry.key ?? entry.name);
        if (key !== undefined) {
          normalized[key.toLowerCase()] = entry.value;
        }
      } else if (Array.isArray(entry) && entry.length >= 2) {
        const key = asString(entry[0]);
        if (key !== undefined) {
          normalized[key.toLowerCase()] = entry[1];
        }
      }
    }
  }

  return normalized;
}

function hasKafkaDltHeaders(rawHeaders: unknown): boolean {
  const headers = normalizeKafkaHeaders(rawHeaders);
  return Object.keys(headers).some(
    (key) =>
      key.startsWith('kafka_dlt-') ||
      key === 'x-original-topic' ||
      key === 'x-delivery-attempts',
  );
}

function isKafkaRecord(item: unknown): boolean {
  if (!isRecord(item)) {
    return false;
  }
  return (
    typeof item.topic === 'string' ||
    ('partition' in item && 'offset' in item) ||
    hasKafkaDltHeaders(item.headers)
  );
}

function formatHeaderError(headers: Record<string, unknown>): string | undefined {
  const excMsg = asString(
    headers['kafka_dlt-exception-message'] ??
      headers['x-exception-message'] ??
      headers['x-error-message'] ??
      headers['x-error'] ??
      headers.error,
  );
  const excFqcn = asString(
    headers['kafka_dlt-exception-fqcn'] ??
      headers['x-exception-fqcn'] ??
      headers['x-exception-class'],
  );

  if (excFqcn !== undefined && excMsg !== undefined) {
    const shortClass = excFqcn.split('.').pop() ?? excFqcn;
    return excMsg.includes(shortClass) || excMsg.includes(excFqcn)
      ? excMsg
      : `${shortClass}: ${excMsg}`;
  }

  return excMsg ?? excFqcn;
}

export function isKafkaSnapshot(snapshot: unknown): boolean {
  if (Array.isArray(snapshot)) {
    return snapshot.some(isKafkaRecord);
  }
  if (!isRecord(snapshot)) {
    return false;
  }

  const broker = asString(snapshot.broker)?.toLowerCase();
  if (broker === 'kafka' || broker === 'apache-kafka') {
    return true;
  }

  if (typeof snapshot.topic === 'string' || typeof snapshot.dltTopic === 'string') {
    return true;
  }

  if (Array.isArray(snapshot.records)) {
    return true;
  }

  if (Array.isArray(snapshot.messages)) {
    return snapshot.messages.some(isKafkaRecord);
  }

  return false;
}

export function parseKafkaSnapshot(
  snapshot: unknown,
  options: ParseOptions = {},
): NormalizedDlqSnapshot {
  let rawRecords: unknown[];
  let capturedAt: string | undefined;
  let topTopic: string | undefined;

  if (Array.isArray(snapshot)) {
    rawRecords = snapshot;
  } else if (isRecord(snapshot)) {
    const list = snapshot.records ?? snapshot.messages;
    if (!Array.isArray(list)) {
      throw new Error(
        'Invalid Kafka DLQ snapshot: expected an array of records or an object with a "records" or "messages" array.',
      );
    }
    rawRecords = list;
    capturedAt = asString(snapshot.capturedAt);
    topTopic = asString(snapshot.topic ?? snapshot.dltTopic ?? snapshot.queue);
  } else {
    throw new Error(
      'Invalid Kafka DLQ snapshot: expected an array of records or an object with a "records" or "messages" array.',
    );
  }

  const referenceNowMs = resolveReferenceNowMs(capturedAt, options.nowMs);
  const defaultQueue = options.queue ?? topTopic ?? 'kafka-dlq';

  const messages: DlqMessage[] = rawRecords.map((rawItem, index) => {
    const item = isRecord(rawItem) ? rawItem : {};
    const headers = normalizeKafkaHeaders(item.headers);

    const recordTopic = asString(item.topic);
    const partition = asNumber(item.partition);
    const offset = asNumber(item.offset);
    const fallbackId =
      partition !== undefined && offset !== undefined
        ? `${recordTopic ?? defaultQueue}-${Math.trunc(partition)}-${Math.trunc(offset)}`
        : `kafka-msg-${index + 1}`;

    const id = pickFirstString(
      [item.id, item.messageId, headers['x-message-id']],
      fallbackId,
    );

    const payload = parsePayload(
      item.value ?? item.payload ?? item.body ?? item.message,
    );

    const deliveryCount = Math.max(
      1,
      Math.round(
        asNumber(
          headers['x-delivery-attempts'] ??
            headers['x-delivery-count'] ??
            headers['x-retry-count'] ??
            headers['kafka_dlt-delivery-attempts'] ??
            item.deliveryCount ??
            item.attempts,
        ) ?? 1,
      ),
    );

    const explicitAge = asNumber(item.ageSeconds);
    const ageSeconds =
      explicitAge !== undefined
        ? Math.max(0, Math.round(explicitAge))
        : computeAgeSeconds(
            item.timestamp ??
              item.CreateTime ??
              headers['kafka_dlt-original-timestamp'] ??
              headers['x-original-timestamp'],
            referenceNowMs,
          );

    const messageType = pickFirstString(
      [
        item.messageType,
        item.type,
        headers['x-message-type'],
        headers['kafka_dlt-message-type'],
        headers.__typeid__,
        headers.type,
        extractMessageTypeFromPayload(payload),
        headers['kafka_dlt-original-topic'],
        headers['x-original-topic'],
        recordTopic,
      ],
      'kafka.record',
    );

    const errorMessage = pickFirstString(
      [
        formatHeaderError(headers),
        item.errorMessage,
        item.error,
        extractErrorFromPayload(payload),
      ],
      typeof payload === 'string' && payload.trim().startsWith('{')
        ? 'Malformed JSON payload in Kafka DLT record'
        : 'Kafka record dead-lettered',
    );

    const msgQueue = pickFirstString(
      [
        recordTopic,
        headers['kafka_dlt-original-topic'],
        headers['x-original-topic'],
        defaultQueue,
      ],
      defaultQueue,
    );

    return {
      id,
      broker: 'kafka',
      queue: msgQueue,
      messageType,
      errorMessage,
      deliveryCount,
      ageSeconds,
      payload,
    };
  });

  const resolvedQueue =
    options.queue ?? topTopic ?? messages[0]?.queue ?? defaultQueue;

  return {
    broker: 'kafka',
    queue: resolvedQueue,
    ...(capturedAt ? { capturedAt } : {}),
    messages,
  };
}
