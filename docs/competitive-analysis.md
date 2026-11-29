# Competitive analysis

What Horae takes from each scheduler it studies. Sources are the projects' own
documentation and, where useful, their source repositories. This is a design
input, not a benchmark.

## Summary

| Project | Core idea | Take from it |
|---|---|---|
| **Quartz** | Job + trigger + job store; misfire instructions; calendars; clustering via DB locks | Job/trigger separation, misfire policies, exclusion calendars, listener model, pluggable store, priorities |
| **Spring `@Scheduled`** | Annotation on a bean method, zero ceremony | Ergonomics: `@HoraeJob` on any bean method, no adapter class |
|| **JobRunr** | Jobs persisted as documents, background workers, dashboard | Durable job records, first-class retry/backoff, embedded ops dashboard |
| **db-scheduler** | One DB table is the queue; `SELECT ... FOR UPDATE SKIP LOCKED` | Lease-based claiming with no in-memory queue to lose on restart |
| **XXL-JOB** | Separate admin (dispatcher) and executor; executor registry | Node identity, explicit executor registration, routing strategies |
| **ElasticJob** | Sharding: one logical job, many slices across nodes | `JobDefinition.shards()` + `JobExecutionContext.shardIndex()` |
|| **PowerJob** | Workflow DAGs, dynamic console, log shipping | `horae-workflow` DAGs, `horae-ops` log store, `horae-extensions` log sink |
|| **Temporal** | Durable execution with replayable workflows | `Checkpointer`, `DurableTimer`, replay and dead-letter history in `horae-workflow` |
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

**Implemented:** core engine, cron, in-memory + JDBC stores, Spring Boot starter,
retries, misfire policies, sharding, backpressure, Micrometer metrics, dead-letter
queue with replay, embedded dashboard, workflow DAGs, MapReduce, checkpoints and
durable timers, config-as-code, Redis/S3/Kubernetes lock providers, a Quartz job
adapter, job log shipping and RabbitMQ/Kafka publishers.

**Now implemented:** a partial Quartz `Scheduler` adapter for the commonly used subset
(`horae-quartz-bridge`), a local throughput harness (`horae-benchmarks`),
versioned SQL migrations, an Actuator health indicator, and a stable per-fire
idempotency key that survives retries, recovery and replay.

**Still open:** a loaded Postgres benchmark at target fleet size, and per-request
dashboard identity via an external identity provider.

### Additional systems reviewed

- **ShedLock** — a lock rather than a scheduler; JDBC/Redis/Mongo/S3/ZooKeeper
  lock providers and `lockAtMostFor`/`lockAtLeastFor` bound clock skew. Take:
  pluggable lock providers, implemented in `horae-extensions` (Redis/S3/Kubernetes).
  They are application-level tools; the scheduler itself coordinates through JDBC leases.
- **DBOS** — Postgres-native durable execution; checkpoints steps in the same
  transaction as business writes. Take: checkpoint/replay in `horae-workflow`,
  plus `OutboxStore`/`OutboxRelay` for transactional event enqueue in `horae-ops`.
- **Kestra** — declarative YAML flows with Git-versioned definitions and a UI
  editing the same source. Take: `ScheduleConfigLoader` for config-as-code and a
  `DefinitionStore` reconciled across pods every five seconds.
- **Quartz .NET 4.x** — ships OpenTelemetry spans and misfire/retry instruments.
  Confirms that instrumentation belongs in core, not bolted on; implemented here
  as a Micrometer `Observation` around every execution.

### Research-driven v1 corrections

Quartz's priority comparator (`priority2 - priority1`) overflows; its listeners
run synchronously on the worker thread; its `Date` API and hardcoded year caps
are unsafe; its `JobDataMap` defaults to unfiltered Java serialization. Horae
already uses `Instant`, bounded fields, version-free string payloads, a small
dialect SPI and async listeners, overflow-safe priority ordering, tenant
identity, idempotency keys, overlap policies and jittered backoff.

## Honest limitations

- Exactly-once execution is impossible without idempotent jobs. Horae provides
  at-most-once during normal operation and at-least-once after node failure. The
  only exactly-once scope is a DB write committed inside a checkpoint transaction.
- A lease can be lost to a long GC pause; heartbeats and configurable lease
  durations reduce but do not eliminate the window. Document it.
- Bounded cron year range (1970-2299) is a deliberate tradeoff for safety.
- The embedded dashboard is a localhost debugging tool; it is not an exposed
  production UI without TLS and an identity provider.
- Redis/S3/Kubernetes lock providers are not wired into the scheduler core and
  do not replace JDBC lease coordination.
- No broker is required; the RabbitMQ/Kafka bridges are optional and add an
  availability dependency when enabled.
