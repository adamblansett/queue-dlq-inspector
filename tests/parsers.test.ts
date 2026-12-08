import { readFileSync } from 'node:fs';
import { resolve } from 'node:path';
import { describe, expect, it } from 'vitest';
import {
  detectBroker,
  parseDlqSnapshot,
  parseRabbitMqSnapshot,
  parseRedisStreamsSnapshot,
  parseSqsSnapshot,
} from '../src/index.js';

function loadFixture(name: string): unknown {
  const path = resolve(process.cwd(), 'fixtures', name);
  return JSON.parse(readFileSync(path, 'utf8')) as unknown;
}

describe('broker DLQ parsers', () => {
  it('parses AWS SQS DLQ snapshots into canonical DlqMessage records', () => {
    const raw = loadFixture('sqs-dlq.json');
    expect(detectBroker(raw)).toBe('sqs');

    const snapshot = parseSqsSnapshot(raw);
    expect(snapshot.broker).toBe('sqs');
    expect(snapshot.queue).toBe('orders-dlq');
    expect(snapshot.messages).toHaveLength(7);

    const first = snapshot.messages[0];
    expect(first).toBeDefined();
    expect(first?.id).toBe('sqs-msg-001');
    expect(first?.messageType).toBe('OrderCreated');
    expect(first?.deliveryCount).toBe(6);
    expect(first?.ageSeconds).toBe(300);
    expect(first?.payload).toEqual({
      type: 'OrderCreated',
      orderId: 'ord_1001',
      amount: 4900,
    });

    const malformed = snapshot.messages[3];
    expect(typeof malformed?.payload).toBe('string');
  });

  it('parses RabbitMQ DLQ snapshots including x-death counts and headers', () => {
    const raw = loadFixture('rabbitmq-dlq.json');
    expect(detectBroker(raw)).toBe('rabbitmq');

    const snapshot = parseRabbitMqSnapshot(raw);
    expect(snapshot.broker).toBe('rabbitmq');
    expect(snapshot.queue).toBe('billing-events-dlq');
    expect(snapshot.messages).toHaveLength(4);

    const first = snapshot.messages[0];
    expect(first?.id).toBe('rmq-001');
    expect(first?.deliveryCount).toBe(4);
    expect(first?.messageType).toBe('InvoiceFinalizeJob');
    expect(first?.errorMessage).toContain('ModelNotFoundException');
    expect(first?.ageSeconds).toBe(1200);
  });

  it('parses Redis Streams XPENDING and XCLAIM entries deterministically', () => {
    const raw = loadFixture('redis-streams-dlq.json');
    expect(detectBroker(raw)).toBe('redis-streams');

    const snapshot = parseRedisStreamsSnapshot(raw);
    expect(snapshot.broker).toBe('redis-streams');
    expect(snapshot.queue).toBe('webhook:deliveries:dlq');
    expect(snapshot.messages).toHaveLength(3);

    expect(snapshot.messages[0]?.deliveryCount).toBe(5);
    expect(snapshot.messages[0]?.ageSeconds).toBe(300);
    expect(snapshot.messages[1]?.ageSeconds).toBe(120);
    expect(snapshot.messages[2]?.id).toBe('1780220000000-0');
    expect(snapshot.messages[2]?.deliveryCount).toBe(3);
    expect(snapshot.messages[2]?.ageSeconds).toBe(95200);
  });

  it('auto-detects broker format via parseDlqSnapshot and rejects unknown shapes', () => {
    const sqs = parseDlqSnapshot(loadFixture('sqs-dlq.json'));
    const rmq = parseDlqSnapshot(loadFixture('rabbitmq-dlq.json'));
    const redis = parseDlqSnapshot(loadFixture('redis-streams-dlq.json'));

    expect(sqs.broker).toBe('sqs');
    expect(rmq.broker).toBe('rabbitmq');
    expect(redis.broker).toBe('redis-streams');

    expect(() => parseDlqSnapshot({ unknown: true })).toThrow(
      /Unable to detect DLQ broker format/,
    );
  });
});
