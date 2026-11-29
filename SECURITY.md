# Security Policy

## Supported versions

| Version | Supported |
|---|---|
| `0.1.x` (pre-1.0, `main`) | Yes |
| Older commits / forks | No |

Horae is pre-1.0 and not yet published to Maven Central. Security fixes land on
`main` and are released from there.

## Reporting a vulnerability

**Do not open a public issue with exploit details.** Use GitHub's private
"Report a vulnerability" flow on this repository if it is available to you
(Security tab → Report a vulnerability). If it is not, open a normal issue that
says only "private security report requested" and I will arrange a private channel.

Useful information: the affected version/commit, steps to reproduce (a minimal test
is ideal), impact, and any suggested fix.

This is a personal, best-effort project with no response SLA — I'll look at reports
as quickly as I can. If a fix needs coordinated disclosure, we can agree a timeline
before anything is published. Please give me a reasonable chance to fix the issue
before public disclosure.

## Scope

**In scope:** `horae-api`, `horae-cron`, `horae-core`, `horae-jdbc`,
`horae-spring-boot-starter`, `horae-ops`, `horae-workflow`, `horae-extensions`,
`horae-quartz-bridge`, the benchmark harness, and the published SQL migrations.

**Out of scope:** third-party services you configure Horae to talk to (Postgres,
Redis, S3, Kafka, RabbitMQ, Kubernetes) — report those to their vendors. Also out of
scope are deployments that expose the embedded dashboard directly to an untrusted
network; the dashboard is a loopback debugging tool with a static token, not an
authenticated production UI.

## Security-relevant design facts

These are documented limits, not vulnerabilities to report as new findings:

- Horae guarantees **at-most-once** during normal operation and **at-least-once**
  after node failure. Exactly-once applies only to a DB write committed inside a
  checkpoint transaction. Callers must make jobs idempotent.
- A lease can be lost to a long GC pause or clock skew. Heartbeats and fencing reduce
  the window but cannot eliminate it.
- A logical fire keeps one idempotency key through retries, recovery and replay.
  Consumers that deduplicate on it must treat a replay as a retry of the same work.
- The embedded dashboard binds to loopback by default and requires a token when bound
  elsewhere. It has no TLS and no identity provider — put an authenticating reverse
  proxy in front of it before exposing it.
- `JobData` carries strings only and is size-bounded; it is not a Java serialization
  mechanism.

Please do report any way to bypass these boundaries, execute code through job data,
escalate a tenant scope, forge a lease completion, or read another tenant's schedules.
