# Security Policy

## Supported Versions

| Version | Supported          |
| ------- | ------------------ |
| 0.1.x   | :white_check_mark: |

## Security Model

`@adamblansett/queue-dlq-inspector` is designed as a **strictly offline** inspection and simulation tool:

- It has **zero runtime dependencies**.
- It makes **no outbound network requests** and does not connect directly to live message brokers.
- It inspects static JSON snapshot files locally. However, DLQ snapshots may contain sensitive customer payloads or credentials—avoid committing production snapshots to version control and sanitize exported reports before sharing.

## Reporting a Vulnerability

If you discover a security vulnerability (for example, prototype pollution, ReDoS in error-signature normalization, or unsafe CLI input handling), please **do not** open a public issue with exploit details.

Instead, report it privately via GitHub Security Advisories:

- `https://github.com/adamblansett/queue-dlq-inspector/security/advisories/new`

Please include:

- A description of the issue and affected version
- Steps or a minimal snapshot/input to reproduce the behavior
- Any suggested remediation, if known

We aim to acknowledge reports within 48 hours and provide a fix or mitigation plan promptly.
