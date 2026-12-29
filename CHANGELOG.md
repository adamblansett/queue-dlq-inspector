# Changelog

All notable changes to `@adamblansett/queue-dlq-inspector` will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [0.2.0] - 2026-12-29

### Added

- Added `.github/workflows/publish-npm.yml` for Node 24 npm release publishing with OIDC Trusted Publishing (`id-token: write`, `npm >= 11.5.1` check), SLSA `--provenance` attestations, idempotent version checks, and optional `NPM_TOKEN` fallback.

### Changed

- Bumped package version to `0.2.0`.
- Updated CLI/SARIF reported version metadata to `0.2.0`.

## [0.1.0] - 2026-12-08

### Added

- **Broker DLQ Parsers & Auto-Detection** (`parseDlqSnapshot`, `detectBroker`):
  - AWS SQS (`parseSqsSnapshot`, `isSqsSnapshot`)
  - RabbitMQ / AMQP with `x-death` and header extraction (`parseRabbitMqSnapshot`, `isRabbitMqSnapshot`)
  - Redis Streams `XPENDING` / `XCLAIM` snapshots (`parseRedisStreamsSnapshot`, `isRedisStreamsSnapshot`)
  - Apache Kafka Dead Letter Topic (DLT) snapshots supporting `records` / `messages` arrays, `kafka_dlt-*` Spring Kafka headers, and `x-exception-message` / `x-original-topic` / `x-delivery-attempts` headers (`parseKafkaSnapshot`, `isKafkaSnapshot`)
- **Poison Message Classification & Clustering** (`inspectDlq`, `classifyPoisonMessage`, `normalizeErrorSignature`, `hashSignature`):
  - Strips UUIDs, timestamps, IPs, numeric IDs, and prefixed identifiers to group failures into deterministic error signature clusters
  - Classifies poison messages (`deserialization-error`, `deterministic-error-pattern`, `http-4xx`, `missing-entity`, `high-delivery-count`), computes age buckets, and scores poison risk (`0–100`)
- **Report Formatters**:
  - Markdown inspection, replay plan, and retry-storm reports (`formatInspectionMarkdown`, `formatReplayPlanMarkdown`, `formatRetryStormMarkdown`)
  - RFC-4180 CSV inspection report export (`formatInspectionCsv`) and CLI `inspect --format csv`
- **Safe Replay Planner** (`planSafeReplay`):
  - Quarantines poison messages, deduplicates identical payloads deterministically, and plans rate-capped replay batches
- **Retry-Storm Simulator** (`simulateRetryStorm`, `createMulberry32`):
  - Deterministic discrete-tick simulation comparing `fixed`, `exponential-jitter`, and `circuit-breaker` retry strategies
- **Sample Fixtures**:
  - `fixtures/sqs-dlq.json`, `fixtures/rabbitmq-dlq.json`, `fixtures/redis-streams-dlq.json`, `fixtures/kafka-dlq.json`
