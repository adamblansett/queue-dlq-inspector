import type {
  BrokerType,
  DlqMessage,
  NormalizedDlqSnapshot,
  ParseOptions,
} from '../types.js';
import { isKafkaSnapshot, parseKafkaSnapshot } from './kafka.js';
import { isRabbitMqSnapshot, parseRabbitMqSnapshot } from './rabbitmq.js';
import {
  isRedisStreamsSnapshot,
  parseRedisStreamsSnapshot,
} from './redis-streams.js';
import { isSqsSnapshot, parseSqsSnapshot } from './sqs.js';
import { asNumber, asString, isRecord, parsePayload } from './utils.js';

function isNormalizedMessage(value: unknown): value is DlqMessage {
  if (!isRecord(value)) {
    return false;
  }
  return (
    typeof value.id === 'string' &&
    (value.broker === 'sqs' ||
      value.broker === 'rabbitmq' ||
      value.broker === 'redis-streams' ||
      value.broker === 'kafka') &&
    typeof value.errorMessage === 'string' &&
    typeof value.deliveryCount === 'number'
  );
}

function isAlreadyNormalizedSnapshot(
  snapshot: unknown,
): snapshot is NormalizedDlqSnapshot {
  if (!isRecord(snapshot) || !Array.isArray(snapshot.messages)) {
    return false;
  }
  const broker = snapshot.broker;
  if (
    broker !== 'sqs' &&
    broker !== 'rabbitmq' &&
    broker !== 'redis-streams' &&
    broker !== 'kafka'
  ) {
    return false;
  }
  if (snapshot.messages.length === 0) {
    return typeof snapshot.queue === 'string';
  }
  return snapshot.messages.every(isNormalizedMessage);
}

function normalizeExistingSnapshot(
  snapshot: NormalizedDlqSnapshot,
  options: ParseOptions,
): NormalizedDlqSnapshot {
  const queue = options.queue ?? snapshot.queue;
  const messages: DlqMessage[] = snapshot.messages.map((msg) => ({
    id: msg.id,
    broker: msg.broker,
    queue: msg.queue || queue,
    messageType: msg.messageType || 'unknown',
    errorMessage: msg.errorMessage,
    deliveryCount: Math.max(1, Math.round(asNumber(msg.deliveryCount) ?? 1)),
    ageSeconds: Math.max(0, Math.round(asNumber(msg.ageSeconds) ?? 0)),
    payload: parsePayload(msg.payload),
  }));

  return {
    broker: snapshot.broker,
    queue,
    ...(snapshot.capturedAt ? { capturedAt: snapshot.capturedAt } : {}),
    messages,
  };
}

export function detectBroker(snapshot: unknown): BrokerType | undefined {
  if (isSqsSnapshot(snapshot)) {
    return 'sqs';
  }
  if (isRedisStreamsSnapshot(snapshot)) {
    return 'redis-streams';
  }
  if (isRabbitMqSnapshot(snapshot)) {
    return 'rabbitmq';
  }
  if (isKafkaSnapshot(snapshot)) {
    return 'kafka';
  }
  if (isRecord(snapshot)) {
    const raw = asString(snapshot.broker)?.toLowerCase();
    if (
      raw === 'sqs' ||
      raw === 'rabbitmq' ||
      raw === 'redis-streams' ||
      raw === 'kafka'
    ) {
      return raw;
    }
  }
  return undefined;
}

export function parseDlqSnapshot(
  snapshot: unknown,
  options: ParseOptions = {},
): NormalizedDlqSnapshot {
  if (isAlreadyNormalizedSnapshot(snapshot)) {
    return normalizeExistingSnapshot(snapshot, options);
  }

  const broker = options.broker ?? detectBroker(snapshot);
  switch (broker) {
    case 'sqs':
      return parseSqsSnapshot(snapshot, options);
    case 'rabbitmq':
      return parseRabbitMqSnapshot(snapshot, options);
    case 'redis-streams':
      return parseRedisStreamsSnapshot(snapshot, options);
    case 'kafka':
      return parseKafkaSnapshot(snapshot, options);
    default:
      throw new Error(
        'Unable to detect DLQ broker format. Expected AWS SQS ("Messages"), RabbitMQ ("x-death" / "properties"), Redis Streams ("XPENDING" / "XCLAIM" entries), or Apache Kafka ("records" / "topic" / "kafka_dlt-*" headers).',
      );
  }
}

export {
  isKafkaSnapshot,
  isRabbitMqSnapshot,
  isRedisStreamsSnapshot,
  isSqsSnapshot,
  parseKafkaSnapshot,
  parseRabbitMqSnapshot,
  parseRedisStreamsSnapshot,
  parseSqsSnapshot,
};
