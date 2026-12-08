# Contributing to `@adamblansett/queue-dlq-inspector`

Thank you for your interest in contributing! This project is a zero-dependency TypeScript library and CLI for offline DLQ inspection, poison-message clustering, safe replay planning, and retry-storm simulation.

## Development Setup

Requirements:

- Node.js `>= 20.0.0`
- npm

Clone the repository and install dev dependencies:

```bash
git clone https://github.com/adamblansett/queue-dlq-inspector.git
cd queue-dlq-inspector
npm install
```

## Verification Checks

Run all checks before opening a pull request:

```bash
npm run lint
npm run typecheck
npm run build
npm test
```

You can also test the built CLI directly against the included fixtures:

```bash
node dist/cli.js inspect fixtures/kafka-dlq.json --format csv
node dist/cli.js plan-replay fixtures/sqs-dlq.json --rate 50 --format json
```

## Architecture & Conventions

- **Zero runtime dependencies**: keep `dependencies` empty in `package.json`; rely only on Node.js built-ins and standard TypeScript.
- **Strict ESM & TypeScript**: all relative imports must use `.js` extensions (`moduleResolution: "Bundler"`), avoid `any`, and pass `tsc --noEmit` with `strict` and `noUncheckedIndexedAccess` enabled.
- **Deterministic & offline**: parsers, analyzers, and the Mulberry32 retry-storm simulator must remain deterministic (accepting `nowMs` or `seed` overrides) and must never perform network calls.

## Adding a New Broker Parser

1. Add the broker identifier to `BrokerType` in `src/types.ts`.
2. Create `src/parsers/<broker>.ts` exporting `is<Broker>Snapshot` and `parse<Broker>Snapshot`.
3. Wire detection and normalization into `src/parsers/index.ts` and re-export from `src/index.ts`.
4. Add a representative fixture under `fixtures/<broker>-dlq.json`.
5. Add unit and CLI tests in `tests/` covering detection, field normalization, edge cases, and error handling.

## License

By contributing, you agree that your contributions will be licensed under the MIT License in [LICENSE](LICENSE).
