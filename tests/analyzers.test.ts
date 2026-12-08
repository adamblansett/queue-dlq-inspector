import { readFileSync } from 'node:fs';
import { resolve } from 'node:path';
import { describe, expect, it } from 'vitest';
import {
  classifyPoisonMessage,
  formatInspectionCsv,
  inspectDlq,
  normalizeErrorSignature,
  planSafeReplay,
} from '../src/index.js';

function parseCsvRows(csv: string): string[][] {
  const rows: string[][] = [];
  let row: string[] = [];
  let cell = '';
  let inQuotes = false;

  for (let i = 0; i < csv.length; i += 1) {
    const ch = csv[i];
    if (inQuotes) {
      if (ch === '"' && csv[i + 1] === '"') {
        cell += '"';
        i += 1;
      } else if (ch === '"') {
        inQuotes = false;
      } else {
        cell += ch;
      }
      continue;
    }

    if (ch === '"') {
      inQuotes = true;
    } else if (ch === ',') {
      row.push(cell);
      cell = '';
    } else if (ch === '\n') {
      row.push(cell);
      rows.push(row);
      row = [];
      cell = '';
    } else if (ch !== '\r') {
      cell += ch;
    }
  }

  row.push(cell);
  rows.push(row);
  return rows;
}

function loadFixture(name: string): unknown {
  const path = resolve(process.cwd(), 'fixtures', name);
  return JSON.parse(readFileSync(path, 'utf8')) as unknown;
}

describe('DLQ inspection and safe replay planner', () => {
  it('strips UUIDs, timestamps, prefixed IDs, IPs, and numeric IDs from error signatures', () => {
    const sigA = normalizeErrorSignature(
      'ValidationError: missing customer_id for order 550e8400-e29b-41d4-a716-446655440001 at 2026-06-01T11:55:00Z',
    );
    const sigB = normalizeErrorSignature(
      'ValidationError: missing customer_id for order 123e4567-e89b-12d3-a456-426614174000 at 2026-06-02T04:12:09.123Z',
    );
    expect(sigA).toBe(sigB);
    expect(sigA).toContain('<uuid>');
    expect(sigA).toContain('<timestamp>');

    const ipSig = normalizeErrorSignature(
      'SMTP ETIMEDOUT connecting to 10.24.8.15:587 for invoice #44120',
    );
    expect(ipSig).toBe('SMTP ETIMEDOUT connecting to <ip> for invoice #<num>');
  });

  it('clusters normalized failures, computes age buckets, and scores poison risk on SQS fixture', () => {
    const report = inspectDlq(loadFixture('sqs-dlq.json'));

    expect(report.totalMessages).toBe(7);
    expect(report.poisonMessageCount).toBe(4);
    expect(report.transientMessageCount).toBe(3);
    expect(report.poisonRiskScore).toBeGreaterThan(40);
    expect(report.poisonRiskScore).toBeLessThanOrEqual(100);

    expect(report.ageBuckets).toEqual({
      under5m: 1,
      from5mTo1h: 4,
      from1hTo24h: 1,
      over24h: 1,
    });

    const validationCluster = report.clusters.find((c) =>
      c.signature.includes('missing required field customer_id'),
    );
    expect(validationCluster?.count).toBe(2);
    expect(validationCluster?.isPoisonCluster).toBe(true);
    expect(validationCluster?.reasons).toContain('deterministic-error-pattern');
  });

  it('does not classify transient HTTP 429/503/502 failures with low delivery counts as poison', () => {
    const report = inspectDlq(loadFixture('redis-streams-dlq.json'));
    expect(report.totalMessages).toBe(3);
    expect(report.poisonMessageCount).toBe(1);
    expect(report.transientMessageCount).toBe(2);

    const poisonIds = report.poisonMessages
      .filter((m) => m.isPoison)
      .map((m) => m.messageId);
    expect(poisonIds).toEqual(['1780314900000-0']);

    const transientAssessment = classifyPoisonMessage({
      id: 'ok-429',
      broker: 'redis-streams',
      queue: 'q',
      messageType: 'Webhook',
      errorMessage: 'HTTP 429 Too Many Requests',
      deliveryCount: 2,
      ageSeconds: 10,
      payload: null,
    });
    expect(transientAssessment.isPoison).toBe(false);
  });

  it('builds a rate-capped, poison-excluding, deduplicated replay plan', () => {
    const plan = planSafeReplay(loadFixture('sqs-dlq.json'), {
      ratePerSec: 25,
      batchSize: 2,
      excludePoison: true,
    });

    expect(plan.quarantinedIds).toEqual([
      'sqs-msg-001',
      'sqs-msg-002',
      'sqs-msg-003',
      'sqs-msg-004',
    ]);
    expect(plan.dedupedIds).toEqual(['sqs-msg-006']);
    expect(plan.replayableIds).toEqual(['sqs-msg-005', 'sqs-msg-007']);
    expect(plan.batchSize).toBe(2);
    expect(plan.ratePerSec).toBe(25);
    expect(plan.delayMs).toBe(80);
    expect(plan.batches).toHaveLength(1);
    expect(plan.batches[0]?.messageIds).toEqual(['sqs-msg-005', 'sqs-msg-007']);
  });

  it('allows including poison messages when excludePoison is false while still deduplicating', () => {
    const plan = planSafeReplay(loadFixture('rabbitmq-dlq.json'), {
      ratePerSec: 50,
      excludePoison: false,
    });

    expect(plan.quarantinedIds).toEqual([]);
    expect(plan.dedupedIds).toEqual(['rmq-004']);
    expect(plan.replayableIds).toEqual(['rmq-001', 'rmq-002', 'rmq-003']);
  });

  it('returns zero poison risk and empty batches for an empty snapshot', () => {
    const empty = { broker: 'sqs', queue: 'empty-dlq', Messages: [] };
    const report = inspectDlq(empty);
    const plan = planSafeReplay(empty);

    expect(report.totalMessages).toBe(0);
    expect(report.poisonRiskScore).toBe(0);
    expect(plan.replayableIds).toEqual([]);
    expect(plan.batches).toEqual([]);
    expect(plan.estimatedDurationSeconds).toBe(0);
  });

  it('inspects Kafka DLT fixture and quarantines poison while deduplicating transient retries', () => {
    const report = inspectDlq(loadFixture('kafka-dlq.json'));
    expect(report.broker).toBe('kafka');
    expect(report.queue).toBe('orders.DLT');
    expect(report.totalMessages).toBe(6);
    expect(report.poisonMessageCount).toBe(4);
    expect(report.transientMessageCount).toBe(2);

    const plan = planSafeReplay(loadFixture('kafka-dlq.json'), { ratePerSec: 20 });
    expect(plan.quarantinedIds).toEqual([
      'orders.DLT-0-1041',
      'orders.DLT-0-1042',
      'orders.DLT-1-215',
      'orders.DLT-1-216',
    ]);
    expect(plan.dedupedIds).toEqual(['orders.DLT-2-89']);
    expect(plan.replayableIds).toEqual(['orders.DLT-2-88']);
  });

  it('exports RFC-4180 CSV with proper escaping for commas, quotes, and newlines', () => {
    const synthetic = {
      broker: 'kafka' as const,
      queue: 'csv-test.DLT',
      messages: [
        {
          id: 'k-1',
          broker: 'kafka' as const,
          queue: 'csv-test.DLT',
          messageType: 'Order,Event',
          errorMessage: 'ValidationError: bad "payload",\nline two',
          deliveryCount: 5,
          ageSeconds: 45,
          payload: null,
        },
      ],
    };

    const report = inspectDlq(synthetic);
    const csv = formatInspectionCsv(report);
    expect(csv).toContain('"Order,Event"');
    expect(csv).toContain('"ValidationError: bad ""payload"",\nline two"');

    const rows = parseCsvRows(csv);
    expect(rows).toHaveLength(2);
    expect(rows[0]).toEqual([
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
    ]);
    expect(rows[1]?.[0]).toBe('kafka');
    expect(rows[1]?.[1]).toBe('csv-test.DLT');
    expect(rows[1]?.[3]).toBe('Order,Event');
    expect(rows[1]?.[7]).toBe('deterministic-error-pattern;high-delivery-count');
    expect(rows[1]?.[11]).toBe('ValidationError: bad "payload",\nline two');
  });

  it('outputs only the CSV header row when inspection report has zero clusters', () => {
    const emptyReport = inspectDlq({ broker: 'kafka', topic: 'empty.DLT', records: [] });
    const csv = formatInspectionCsv(emptyReport);
    const rows = parseCsvRows(csv);
    expect(rows).toHaveLength(1);
    expect(rows[0]?.[0]).toBe('broker');
    expect(rows[0]?.[11]).toBe('sample_error_message');
  });
});
