# `@adamblansett/queue-dlq-inspector`

Zero-dependency CLI and TypeScript library for inspecting dead-letter queue (DLQ) snapshots from **AWS SQS**, **RabbitMQ**, **Redis Streams**, and **Apache Kafka (DLT)**, clustering deterministic poison messages, generating rate-capped safe replay plans, and simulating retry-storm amplification.

> **Important DLQ Replay Disclaimer (Prevent Duplicate Side Effects):**
> `queue-dlq-inspector` is an open-source dead-letter queue inspection and replay-planning tool provided **"as is"**, without warranty of any kind, under the MIT License. Verify destination queues, idempotency handling, and replay rate limits in staging before executing replays to avoid duplicate side effects or unintended traffic spikes.
> **AI & Automated Output Notice:** AI models and automated tools can make mistakes—outputs may be inaccurate, incomplete, outdated, or hallucinated and do not constitute financial, investment, accounting, tax, legal, or other professional advice. Always verify results independently with a qualified professional before acting or relying on them.
> **No Liability (Use at Your Own Risk):** Neither the author nor any contributors shall be held liable for any direct, indirect, incidental, consequential, financial, or other damages, losses, penalties, or decisions arising from the use of or reliance on this software or its outputs.

---

## 60-Second Quickstart

```bash
npm install -g @adamblansett/queue-dlq-inspector
```

Or run directly with `npx`:

```bash
# 1. Inspect an SQS, RabbitMQ, Redis Streams, or Apache Kafka DLT snapshot
npx @adamblansett/queue-dlq-inspector inspect fixtures/sqs-dlq.json --format markdown
npx @adamblansett/queue-dlq-inspector inspect fixtures/kafka-dlq.json --format csv

# 2. Build a rate-capped, poison-excluding, deduplicated replay plan
npx @adamblansett/queue-dlq-inspector plan-replay fixtures/sqs-dlq.json --rate 50 --exclude-poison --format json

# 3. Simulate retry-storm amplification under a downstream outage
npx @adamblansett/queue-dlq-inspector simulate --concurrency 50 --error-rate 0.8 --retries 3 --strategy circuit-breaker --seed 42
```

---

## CLI Commands

### `inspect`

Normalizes broker-specific DLQ exports into canonical `DlqMessage` records, strips UUIDs/timestamps/IDs to cluster failures by normalized error signature, flags deterministic poison messages (`deserialization-error`, `deterministic-error-pattern`, `http-4xx`, `missing-entity`, `high-delivery-count`), and computes age buckets (`<5m`, `5m-1h`, `1h-24h`, `>24h`) plus a `0–100` `poisonRiskScore`.

```bash
queue-dlq-inspector inspect fixtures/sqs-dlq.json --format json
queue-dlq-inspector inspect fixtures/rabbitmq-dlq.json --format markdown
queue-dlq-inspector inspect fixtures/redis-streams-dlq.json --format json
queue-dlq-inspector inspect fixtures/kafka-dlq.json --format csv
```

Supported Kafka Dead Letter Topic (DLT) fields include `records` / `messages` arrays with `topic`, `partition`, `offset`, `timestamp`, `value` / `payload`, and headers such as `kafka_dlt-exception-message`, `kafka_dlt-exception-fqcn`, `kafka_dlt-original-topic`, `x-exception-message`, `x-original-topic`, and `x-delivery-attempts`.

Use `--format csv` with `inspect` to export an RFC-4180 CSV table of error signature clusters suitable for spreadsheets or incident tickets.

### `plan-replay`

Generates a deterministic, rate-capped replay plan that quarantines poison messages (`quarantinedIds`), deduplicates identical payloads (`dedupedIds`), and batches remaining transient failures (`replayableIds`) with explicit `batchSize`, `ratePerSec`, and `delayMs` pacing.

```bash
queue-dlq-inspector plan-replay fixtures/sqs-dlq.json --rate 50 --exclude-poison --format json
queue-dlq-inspector plan-replay fixtures/rabbitmq-dlq.json --rate 25 --batch-size 10 --format markdown
```

### `simulate`

Runs a deterministic discrete-tick outage simulation (using a seeded Mulberry32 PRNG) comparing `fixed`, `exponential-jitter`, and `circuit-breaker` retry strategies:

```bash
queue-dlq-inspector simulate --concurrency 60 --error-rate 0.85 --retries 3 --strategy fixed --seed 42 --format json
queue-dlq-inspector simulate --concurrency 60 --error-rate 0.85 --retries 3 --strategy exponential-jitter --seed 42 --format json
queue-dlq-inspector simulate --concurrency 60 --error-rate 0.85 --retries 3 --strategy circuit-breaker --seed 42 --format json
```

Outputs `amplificationFactor`, `peakQueueDepth`, `totalAttempts`, `succeededJobs`, `deadLetteredJobs`, `circuitShortCircuited`, and `duplicateDeliveriesWithoutIdempotency`.

---

## Programmatic TypeScript API

```ts
import {
  formatInspectionCsv,
  inspectDlq,
  parseDlqSnapshot,
  planSafeReplay,
  simulateRetryStorm,
} from '@adamblansett/queue-dlq-inspector';

const normalized = parseDlqSnapshot(rawBrokerJson);
const report = inspectDlq(normalized);
const csvReport = formatInspectionCsv(report);
const replayPlan = planSafeReplay(normalized, {
  ratePerSec: 50,
  excludePoison: true,
});
const sim = simulateRetryStorm({
  concurrency: 50,
  errorRate: 0.8,
  retries: 3,
  strategy: 'circuit-breaker',
  seed: 42,
});
```

---

## Related Projects

- [`laravel-queue-dlq-guard`](https://github.com/adamblansett/laravel-queue-dlq-guard) — Poison-job quarantine, rate-limited safe replay, and failure-spike alerting for Laravel 11 & 12 queues (`database`, `redis`, `sqs`).
- [`webhook-reliability-workbench`](https://github.com/adamblansett/webhook-reliability-workbench) — Webhook signature verification, idempotent delivery modeling, and replay reliability tooling.

---

## License

MIT © 2026 Adam Blansett
