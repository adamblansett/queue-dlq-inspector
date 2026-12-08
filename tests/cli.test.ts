import { readFileSync } from 'node:fs';
import { describe, expect, it } from 'vitest';
import { runCli } from '../src/cli.js';
import type {
  DlqInspectionReport,
  ReplayPlan,
  RetryStormResult,
} from '../src/types.js';

function createMemoryIo() {
  const stdoutLines: string[] = [];
  const stderrLines: string[] = [];
  return {
    stdoutLines,
    stderrLines,
    io: {
      stdout: (text: string) => stdoutLines.push(text),
      stderr: (text: string) => stderrLines.push(text),
      readFile: (filePath: string) => readFileSync(filePath, 'utf8'),
    },
  };
}

describe('queue-dlq-inspector CLI', () => {
  it('runs inspect command and outputs valid JSON', () => {
    const { stdoutLines, stderrLines, io } = createMemoryIo();
    const code = runCli(
      ['inspect', 'fixtures/sqs-dlq.json', '--format', 'json'],
      io,
    );

    expect(code).toBe(0);
    expect(stderrLines).toEqual([]);
    const parsed = JSON.parse(stdoutLines.join('\n')) as DlqInspectionReport;
    expect(parsed.broker).toBe('sqs');
    expect(parsed.totalMessages).toBe(7);
    expect(parsed.poisonMessageCount).toBe(4);
  });

  it('runs plan-replay command with rate and exclude-poison flags in JSON and markdown', () => {
    const jsonIo = createMemoryIo();
    const jsonCode = runCli(
      [
        'plan-replay',
        'fixtures/rabbitmq-dlq.json',
        '--rate',
        '20',
        '--exclude-poison',
        '--format',
        'json',
      ],
      jsonIo.io,
    );

    expect(jsonCode).toBe(0);
    const plan = JSON.parse(jsonIo.stdoutLines.join('\n')) as ReplayPlan;
    expect(plan.broker).toBe('rabbitmq');
    expect(plan.ratePerSec).toBe(20);
    expect(plan.quarantinedIds).toEqual(['rmq-001', 'rmq-002']);
    expect(plan.dedupedIds).toEqual(['rmq-004']);
    expect(plan.replayableIds).toEqual(['rmq-003']);

    const mdIo = createMemoryIo();
    const mdCode = runCli(
      ['plan-replay', 'fixtures/rabbitmq-dlq.json', '--format', 'markdown'],
      mdIo.io,
    );
    expect(mdCode).toBe(0);
    expect(mdIo.stdoutLines.join('\n')).toContain('# Safe Replay Plan');
  });

  it('runs simulate command with all required flags and outputs structured metrics', () => {
    const { stdoutLines, stderrLines, io } = createMemoryIo();
    const code = runCli(
      [
        'simulate',
        '--concurrency',
        '40',
        '--error-rate',
        '0.8',
        '--retries',
        '3',
        '--strategy',
        'circuit-breaker',
        '--seed',
        '42',
        '--format',
        'json',
      ],
      io,
    );

    expect(code).toBe(0);
    expect(stderrLines).toEqual([]);
    const result = JSON.parse(stdoutLines.join('\n')) as RetryStormResult;
    expect(result.strategy).toBe('circuit-breaker');
    expect(result.seed).toBe(42);
    expect(result.concurrency).toBe(40);
    expect(result.amplificationFactor).toBeGreaterThan(0);
  });

  it('handles --help, --version, and invalid CLI usage with appropriate exit codes', () => {
    const helpIo = createMemoryIo();
    expect(runCli(['--help'], helpIo.io)).toBe(0);
    expect(helpIo.stdoutLines.join('\n')).toContain('queue-dlq-inspector');

    const versionIo = createMemoryIo();
    expect(runCli(['--version'], versionIo.io)).toBe(0);
    expect(versionIo.stdoutLines[0]).toBe('0.1.0');

    const errorIo = createMemoryIo();
    expect(runCli(['simulate', '--concurrency', '10'], errorIo.io)).toBe(1);
    expect(errorIo.stderrLines.join('\n')).toContain('Error:');
  });

  it('runs inspect command on Kafka fixture with --format csv and valid RFC-4180 output', () => {
    const { stdoutLines, stderrLines, io } = createMemoryIo();
    const code = runCli(
      ['inspect', 'fixtures/kafka-dlq.json', '--format', 'csv'],
      io,
    );

    expect(code).toBe(0);
    expect(stderrLines).toEqual([]);
    const csv = stdoutLines.join('\n');
    const lines = csv.split('\n');
    expect(lines[0]).toBe(
      'broker,queue,signature_hash,message_type,count,poison_count,is_poison_cluster,reasons,max_delivery_count,avg_age_seconds,signature,sample_error_message',
    );
    expect(lines).toHaveLength(5);
    expect(csv).toContain('kafka,orders.DLT,');
    expect(csv).toContain('"ValidationException: ValidationError: missing required field customer_id,');
    expect(csv).toContain('""vip-99""');
  });

  it('runs inspect command on Kafka fixture with --format json', () => {
    const { stdoutLines, stderrLines, io } = createMemoryIo();
    const code = runCli(
      ['inspect', 'fixtures/kafka-dlq.json', '--format', 'json'],
      io,
    );

    expect(code).toBe(0);
    expect(stderrLines).toEqual([]);
    const report = JSON.parse(stdoutLines.join('\n')) as DlqInspectionReport;
    expect(report.broker).toBe('kafka');
    expect(report.queue).toBe('orders.DLT');
    expect(report.totalMessages).toBe(6);
    expect(report.clusters).toHaveLength(4);
  });

  it('rejects unsupported --format csv on plan-replay and invalid --format flags', () => {
    const replayCsvIo = createMemoryIo();
    expect(
      runCli(['plan-replay', 'fixtures/kafka-dlq.json', '--format', 'csv'], replayCsvIo.io),
    ).toBe(1);
    expect(replayCsvIo.stderrLines.join('\n')).toContain('CSV format is only supported');

    const badFormatIo = createMemoryIo();
    expect(
      runCli(['inspect', 'fixtures/kafka-dlq.json', '--format', 'xml'], badFormatIo.io),
    ).toBe(1);
    expect(badFormatIo.stderrLines.join('\n')).toContain('Invalid --format value');
  });
});
