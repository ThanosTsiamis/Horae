# Competitive analysis

What Horae takes from each scheduler it studies. Sources are the projects' own
documentation and, where useful, their source repositories. This is a design
input, not a benchmark.

## Summary

| Project | Core idea | Take from it |
|---|---|---|
| **Quartz** | Job + trigger + job store; misfire instructions; calendars; clustering via DB locks | Job/trigger separation, misfire policies, exclusion calendars, listener model, pluggable store, priorities |
| **Spring `@Scheduled`** | Annotation on a bean method, zero ceremony | Ergonomics: `@HoraeJob` on any bean method, no adapter class |
| **JobRunr** | Jobs persisted as documents, background workers, dashboard | Durable job records, first-class retry/backoff, dashboards (later) |
| **db-scheduler** | One DB table is the queue; `SELECT ... FOR UPDATE SKIP LOCKED` | Lease-based claiming with no in-memory queue to lose on restart |
| **XXL-JOB** | Separate admin (dispatcher) and executor; executor registry | Node identity, explicit executor registration, routing strategies |
| **ElasticJob** | Sharding: one logical job, many slices across nodes | `JobDefinition.shards()` + `JobExecutionContext.shardIndex()` |
| **PowerJob** | Workflow DAGs, dynamic console, log shipping | Planned: workflow module, log shipping (post-v1) |
| **Temporal** | Durable execution with replayable workflows | Inspiration for future durable-workflow module, not v1 |
| **Kubernetes CronJob** | Declarative schedule, pod-per-run | Cloud-native config, no special-purpose scheduler process |
| **AWS EventBridge / Azure Durable** | Managed schedules and durable orchestration | Multi-tenant routing ideas; confirms "schedule + work + state" is the right model |
| **Hangfire / Sidekiq / Celery** | Queue-first background jobs | Dead-letter + replay semantics, at-least-once honesty |

## What the good ones do that Quartz does not

1. **Modern time API** — `Instant` and `Duration`, explicit `ZoneId`, no `Date`.
2. **No reflection-based instantiation** — jobs are functions or managed beans.
3. **Observability built in** — metrics on every state transition; context propagation.
4. **Durable claims, not in-memory queues** — restart safety without special recovery folklore.
5. **Retries and backoff in the definition** — not caller boilerplate.
6. **Horizontal scaling as the default** — lease ownership rather than a single coordinator.
7. **Small, typed APIs** — records, enums, validated builders.
8. **Zero-dashboard config** — annotations/properties, not XML.

## Priorities for Horae

**v1:** core engine, cron, in-memory + JDBC stores, Spring Boot starter, retries,
misfire policies, sharding, backpressure, Micrometer metrics, clean docs.

**Later:** dead-letter queue with replay, dashboard, workflow DAGs, Redis/S3 stores,
migration bridge from Quartz, job-specific log shipping.

### Additional systems reviewed

- **ShedLock** — a lock rather than a scheduler; JDBC/Redis/Mongo/S3/ZooKeeper
  lock providers and `lockAtMostFor`/`lockAtLeastFor` bound clock skew. Take:
  pluggable lock providers and an explicit minimum-lock duration (deferred).
- **DBOS** — Postgres-native durable execution; checkpoints steps in the same
  transaction as business writes. Take: transactional enqueue and per-tenant
  dynamic schedules (deferred).
- **Kestra** — declarative YAML flows with Git-versioned definitions and a UI
  editing the same source. Take: config-as-code with no drift (deferred).
- **Quartz .NET 4.x** — ships OpenTelemetry spans and misfire/retry instruments.
  Confirms that instrumentation belongs in core, not bolted on; implemented here
  as a Micrometer `Observation` around every execution.

### Research-driven v1 corrections

Quartz's priority comparator (`priority2 - priority1`) overflows; its listeners
run synchronously on the worker thread; its `Date` API and hardcoded year caps
are unsafe; its `JobDataMap` defaults to unfiltered Java serialization. Horae
already uses `Instant`, bounded fields, versioned-free string payloads, a small
dialect SPI and (now) async listeners, overflow-safe priority ordering, tenant
identity, idempotency keys, overlap policies and jittered backoff.

## Honest limitations

- Exactly-once execution is impossible without idempotent jobs. Horae provides
  at-most-once during normal operation and at-least-once after node failure.
- A lease can be lost to a long GC pause; heartbeats and configurable lease
  durations reduce but do not eliminate the window. Document it.
- Bounded cron year range (1970-2299) is a deliberate tradeoff for safety.
