#!/usr/bin/env node
import { readFileSync } from 'node:fs';
import { resolve } from 'node:path';
import { pathToFileURL } from 'node:url';
import {
  formatInspectionCsv,
  formatInspectionMarkdown,
  inspectDlq,
} from './analyzers/inspector.js';
import { formatReplayPlanMarkdown, planSafeReplay } from './analyzers/replay-planner.js';
import {
  formatRetryStormMarkdown,
  simulateRetryStorm,
} from './analyzers/retry-simulator.js';
import type { CliIo, OutputFormat, RetryStrategy } from './types.js';

const VERSION = '0.1.0';

const HELP_TEXT = `queue-dlq-inspector (v${VERSION}) — Broker-agnostic DLQ inspection, poison clustering, safe replay planner & retry-storm simulator

Usage:
  queue-dlq-inspector inspect <snapshot.json> [--format json|markdown|csv]
  queue-dlq-inspector plan-replay <snapshot.json> [--rate 50] [--batch-size <N>] [--exclude-poison | --include-poison] [--format json|markdown]
  queue-dlq-inspector simulate --concurrency <N> --error-rate <0..1> --retries <K> --strategy <fixed|exponential-jitter|circuit-breaker> [--seed 42] [--format json|markdown]
  queue-dlq-inspector --help | --version
`;

interface ParsedArgs {
  positionals: string[];
  format: OutputFormat;
  rate: number;
  batchSize?: number;
  excludePoison: boolean;
  dedupe: boolean;
  concurrency?: number;
  errorRate?: number;
  retries?: number;
  strategy?: RetryStrategy;
  seed: number;
  help: boolean;
  version: boolean;
}

function readOptionValue(
  args: string[],
  index: number,
  inlineValue: string | undefined,
  flagName: string,
): { value: string; nextIndex: number } {
  if (inlineValue !== undefined) {
    return { value: inlineValue, nextIndex: index };
  }
  const next = args[index + 1];
  if (next === undefined || next.startsWith('--')) {
    throw new Error(`Missing value for ${flagName}`);
  }
  return { value: next, nextIndex: index + 1 };
}

function parseNumericFlag(raw: string, flagName: string): number {
  const num = Number(raw);
  if (!Number.isFinite(num)) {
    throw new Error(`Invalid numeric value for ${flagName}: "${raw}"`);
  }
  return num;
}

function parseBooleanValue(raw: string, flagName: string): boolean {
  const normalized = raw.trim().toLowerCase();
  if (normalized === 'true' || normalized === '1' || normalized === 'yes') {
    return true;
  }
  if (normalized === 'false' || normalized === '0' || normalized === 'no') {
    return false;
  }
  throw new Error(`Invalid boolean value for ${flagName}: "${raw}"`);
}

function parseCliArgs(args: string[]): ParsedArgs {
  const parsed: ParsedArgs = {
    positionals: [],
    format: 'markdown',
    rate: 50,
    excludePoison: true,
    dedupe: true,
    seed: 42,
    help: false,
    version: false,
  };

  for (let i = 0; i < args.length; i += 1) {
    const token = args[i];
    if (token === undefined) {
      continue;
    }

    if (token === '-h' || token === '--help') {
      parsed.help = true;
      continue;
    }
    if (token === '-v' || token === '--version') {
      parsed.version = true;
      continue;
    }
    if (token === '--exclude-poison') {
      parsed.excludePoison = true;
      continue;
    }
    if (token === '--include-poison') {
      parsed.excludePoison = false;
      continue;
    }
    if (token === '--no-dedupe') {
      parsed.dedupe = false;
      continue;
    }

    if (token.startsWith('--')) {
      const eqIndex = token.indexOf('=');
      const flagName = eqIndex === -1 ? token : token.slice(0, eqIndex);
      const inlineValue = eqIndex === -1 ? undefined : token.slice(eqIndex + 1);

      switch (flagName) {
        case '--format': {
          const { value, nextIndex } = readOptionValue(
            args,
            i,
            inlineValue,
            flagName,
          );
          i = nextIndex;
          if (value !== 'json' && value !== 'markdown' && value !== 'csv') {
            throw new Error(
              `Invalid --format value "${value}". Expected "json", "markdown", or "csv".`,
            );
          }
          parsed.format = value;
          break;
        }
        case '--rate': {
          const { value, nextIndex } = readOptionValue(
            args,
            i,
            inlineValue,
            flagName,
          );
          i = nextIndex;
          parsed.rate = parseNumericFlag(value, flagName);
          break;
        }
        case '--batch-size': {
          const { value, nextIndex } = readOptionValue(
            args,
            i,
            inlineValue,
            flagName,
          );
          i = nextIndex;
          parsed.batchSize = parseNumericFlag(value, flagName);
          break;
        }
        case '--exclude-poison': {
          parsed.excludePoison =
            inlineValue !== undefined
              ? parseBooleanValue(inlineValue, flagName)
              : true;
          break;
        }
        case '--concurrency': {
          const { value, nextIndex } = readOptionValue(
            args,
            i,
            inlineValue,
            flagName,
          );
          i = nextIndex;
          parsed.concurrency = parseNumericFlag(value, flagName);
          break;
        }
        case '--error-rate': {
          const { value, nextIndex } = readOptionValue(
            args,
            i,
            inlineValue,
            flagName,
          );
          i = nextIndex;
          parsed.errorRate = parseNumericFlag(value, flagName);
          break;
        }
        case '--retries': {
          const { value, nextIndex } = readOptionValue(
            args,
            i,
            inlineValue,
            flagName,
          );
          i = nextIndex;
          parsed.retries = parseNumericFlag(value, flagName);
          break;
        }
        case '--strategy': {
          const { value, nextIndex } = readOptionValue(
            args,
            i,
            inlineValue,
            flagName,
          );
          i = nextIndex;
          if (
            value !== 'fixed' &&
            value !== 'exponential-jitter' &&
            value !== 'circuit-breaker'
          ) {
            throw new Error(
              `Invalid --strategy "${value}". Expected "fixed", "exponential-jitter", or "circuit-breaker".`,
            );
          }
          parsed.strategy = value;
          break;
        }
        case '--seed': {
          const { value, nextIndex } = readOptionValue(
            args,
            i,
            inlineValue,
            flagName,
          );
          i = nextIndex;
          parsed.seed = parseNumericFlag(value, flagName);
          break;
        }
        default:
          throw new Error(`Unknown option: ${flagName}`);
      }
      continue;
    }

    parsed.positionals.push(token);
  }

  return parsed;
}

function loadJsonSnapshot(filePath: string, io: CliIo): unknown {
  const resolved = resolve(filePath);
  const raw = io.readFile(resolved);
  return JSON.parse(raw) as unknown;
}

function defaultIo(): CliIo {
  return {
    stdout: (text: string) => {
      process.stdout.write(`${text}\n`);
    },
    stderr: (text: string) => {
      process.stderr.write(`${text}\n`);
    },
    readFile: (filePath: string) => readFileSync(filePath, 'utf8'),
  };
}

export function runCli(argv: string[], ioOverrides: Partial<CliIo> = {}): number {
  const io: CliIo = {
    ...defaultIo(),
    ...ioOverrides,
  };

  try {
    const parsed = parseCliArgs(argv);

    if (parsed.version) {
      io.stdout(VERSION);
      return 0;
    }

    if (parsed.help || parsed.positionals.length === 0) {
      io.stdout(HELP_TEXT);
      return 0;
    }

    const [command, targetPath] = parsed.positionals;

    switch (command) {
      case 'inspect': {
        if (!targetPath) {
          throw new Error('inspect requires a <snapshot.json> path.');
        }
        const snapshot = loadJsonSnapshot(targetPath, io);
        const report = inspectDlq(snapshot);
        const output =
          parsed.format === 'json'
            ? JSON.stringify(report, null, 2)
            : parsed.format === 'csv'
              ? formatInspectionCsv(report)
              : formatInspectionMarkdown(report);
        io.stdout(output);
        return 0;
      }

      case 'plan-replay': {
        if (!targetPath) {
          throw new Error('plan-replay requires a <snapshot.json> path.');
        }
        if (parsed.format === 'csv') {
          throw new Error('CSV format is only supported for the "inspect" command.');
        }
        const snapshot = loadJsonSnapshot(targetPath, io);
        const plan = planSafeReplay(snapshot, {
          ratePerSec: parsed.rate,
          batchSize: parsed.batchSize,
          excludePoison: parsed.excludePoison,
          dedupe: parsed.dedupe,
        });
        io.stdout(
          parsed.format === 'json'
            ? JSON.stringify(plan, null, 2)
            : formatReplayPlanMarkdown(plan),
        );
        return 0;
      }

      case 'simulate': {
        if (parsed.format === 'csv') {
          throw new Error('CSV format is only supported for the "inspect" command.');
        }
        if (
          parsed.concurrency === undefined ||
          parsed.errorRate === undefined ||
          parsed.retries === undefined ||
          parsed.strategy === undefined
        ) {
          throw new Error(
            'simulate requires --concurrency <N>, --error-rate <0..1>, --retries <K>, and --strategy <fixed|exponential-jitter|circuit-breaker>.',
          );
        }
        const result = simulateRetryStorm({
          concurrency: parsed.concurrency,
          errorRate: parsed.errorRate,
          retries: parsed.retries,
          strategy: parsed.strategy,
          seed: parsed.seed,
        });
        io.stdout(
          parsed.format === 'json'
            ? JSON.stringify(result, null, 2)
            : formatRetryStormMarkdown(result),
        );
        return 0;
      }

      default:
        throw new Error(`Unknown command "${command}". Run --help for usage.`);
    }
  } catch (error) {
    const message = error instanceof Error ? error.message : String(error);
    io.stderr(`Error: ${message}`);
    return 1;
  }
}

const invokedScript = process.argv[1];
if (invokedScript !== undefined) {
  const invokedUrl = pathToFileURL(resolve(invokedScript)).href;
  if (import.meta.url === invokedUrl) {
    const exitCode = runCli(process.argv.slice(2));
    if (exitCode !== 0) {
      process.exitCode = exitCode;
    }
  }
}
