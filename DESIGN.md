# Horae — design rationale

## Why another scheduler?

Quartz is a solid piece of engineering that has aged in places. The problem is not that it is
bad software; it is that its contracts were frozen in a different era of Java. Horae keeps the
semantics that users actually depend on and rewrites the contracts around them.

This document is the current design contract. Where a future idea is mentioned it is
explicitly labelled; everything else reflects the code in this repository.

---

## 1. What Horae keeps from Quartz

| Quartz concept | Kept as | Why it is worth keeping |
|---|---|---|
| `Job` / `Trigger` separation | `JobDefinition` + `Schedule` | Lets one job be scheduled many ways and one schedule target many jobs. Still the right model. |
| Job groups / trigger groups | `JobId.named(group, name)` | Needed for bulk pause/resume and for namespace separation in shared stores. |
|| Simple / cron / calendar schedules | `Schedule` sealed interface with `Once`, `FixedRate`, `Cron` (plus `FlexibleWindow` and calendar filtering) | Covers virtually all real workloads. |
| Misfire instructions | `MisfirePolicy` enum | What to do after a pause/OOM/deploy is a real decision users must make explicitly. |
|| Calendars (holiday exclusions) | `CalendarDefinition` + `CalendarStore`, referenced by `JobDefinition.calendars(...)`; `ExclusionCalendar` remains a pure predicate | Named, persistent calendars are wired into fire-time filtering. |
| Listeners | `JobListener` with default methods | Observability and cross-cutting hooks without polluting job code. |
|| Pluggable job store | `JobStore` SPI | In-memory for tests, JDBC for production. The SPI covers registration, claiming, completion, heartbeats, expiry recovery and bounded listing. |
| Clustering / failover | Lease-based claiming in `JdbcJobStore` | Multiple nodes must never double-fire a job. |
| Priority | `priority` on `JobDefinition` | Needed when the executor is saturated. |
|| `DurableJob` / `StatefulJob` distinctions | `OverlapPolicy` (`ALLOW` / `FORBID` / `REPLACE`) plus `maxConcurrency` | Prevents overlapping runs without the annotation magic. |
|| Built-in jobs | Not implemented; intentionally out of scope | Users supply their own `Job` implementations. |

---

## 2. What Horae deliberately breaks

These are the Quartz behaviours that motivated the fork-by-rewrite rather than a fork:

| Quartz pain | Horae decision |
|---|---|
| `java.util.Date` everywhere, time zones implicit | `Instant` for fire times; `ZoneId` explicit on cron schedules; `Duration` for delays. |
| `Job` must have a public no-arg constructor; reflection instantiates it | A job is a `Job` functional interface or a supplied instance / `Supplier`. Spring beans are first-class with no adapter class. |
| `execute()` throws `JobExecutionException`; virtually every API throws `SchedulerException` | Unchecked `HoraeException` with an error code. Callers can ignore failures without ceremony. |
| Mutable builders everywhere; `JobDataMap` is a mutable `HashMap` with magic `put/putIfAbsent` semantics | Immutable records; `JobData` is an unmodifiable map copied at registration. |
| Stringly-typed `(name, group)` keys, with a juga that uses `JobKey` but still allows arbitrary strings | `JobId` / `ScheduleId` records that validate their components. |
|| `JobStore` is a ~734-line interface with 40+ methods | `JobStore` is a narrow SPI: `instanceId`, `register`/`registerIfAbsent`, `unregister`, `claimDue`, `complete`, `skipAll`, `release`, `heartbeat`, `recoverExpired`, `state`, bounded `list`/`count`, `pause`/`resume`/`triggerNow`, `close`. |
|| Cron parser uses `Date`, `Calendar` rollover and an unbounded year expansion | Bounded fields validated at parse time; fire times computed via `ZonedDateTime` with no mutable global state. Year range is explicitly capped. |
| Clustering relies on DB-specific lock SQL copied across 7 dialects and a "cluster check-in" failure that can mark nodes dead | Lease + heartbeat ownership, `SELECT ... FOR UPDATE SKIP LOCKED` where the DB supports it, graceful fallback with vendor-specific SQL injected via a `Dialect` strategy. |
| Configuration via `quartz.properties`, string keys, string values, reflection-loaded classes | Java config and Spring Boot `@ConfigurationProperties`; enums and types, not strings. |
| Misfire handling is a trigger subclass zoo (`SimpleTrigger.MISFIRE_INSTRUCTION_...`) | One `MisfirePolicy` enum interpreted by the scheduler. |
|| `QuartzSchedulerThread` polls with `Thread.sleep`, thread pools are fixed-size | `ScheduledExecutorService` tick, a FIFO admission executor and a virtual-thread-per-job executor. Concurrency is bounded by semaphores, not a fixed worker pool. |
|| No first-class retries, backoff, timeout, or idempotency | `RetryPolicy`, `JobDefinition.timeout(...)` and an idempotency key on every `JobExecutionContext`, with `DurableDeduplicator` available in core. |
| No metrics/tracing hooks | Micrometer `MeterRegistry` + Observation hooks in core; Spring Boot Actuator auto-configures them. |
| Singleton `Scheduler` factory magic (`StdSchedulerFactory`) | `Horae` is constructed explicitly with a store, a clock, and an executor — trivially testable. |

---

## 3. Ideas borrowed from competitors

Research notes on the competitive landscape are tracked in `docs/competitive-analysis.md`.
The features worth stealing, in priority order:

### Implemented in the foundation

- **db-scheduler / JobRunr:** jobs are stored as rows and claimed with a DB lock; no in-memory
  queue to lose on restart. → lease-based `JdbcJobStore`.
- **JobRunr:** retries and backoff are part of the job definition, not caller boilerplate.
  → `RetryPolicy` in `JobDefinition`.
- **XXL-JOB / PowerJob:** explicit executor registration and a single responsibility boundary
  between "dispatcher" and "worker". → `Horae` node id + `JobStore` claim protocol.
- **Spring `@Scheduled`:** annotation-driven registration is the ergonomic baseline.
  → `@HoraeJob` on methods, with a fallback API for dynamic registration.
- **Micrometer (Spring Boot ecosystem):** metrics are not an afterthought.
  → `horae.jobs.*` counters/timers wired by default in the starter.
- **Kubernetes CronJob / EventBridge:** a job is just a unit of work plus a schedule; no
  special-purpose process. → Horae runs embedded in any Spring Boot service.

### Extended milestone — now required and implemented

- **Temporal / DBOS:** checkpointing, durable timers, replay and dead-letter history — `horae-workflow` + `horae-api/failure`.
- **ElasticJob:** sharding across nodes — `JobDefinition.shards()` with shard-index-aware completion.
- **PowerJob:** workflow DAGs, MapReduce fan-out and log shipping — `horae-workflow` + `horae-ops` + `horae-extensions`.
- **Hangfire/Sidekiq:** dashboard and dead-letter queue with replay — `horae-ops` + `FailureStore`/`ReplayResult`.
- **AWS EventBridge:** event routing, outbox and broker bridges — `horae-ops` + `horae-extensions`.

---

## 4. Implemented API

These snippets compile against the current API.

```java
JobDefinition report = JobDefinition.named("nightly-report")
    .running(context -> { /* work */ })
    .withRetry(RetryPolicy.exponential(Duration.ofSeconds(1), 5))
    .timeout(Duration.ofMinutes(10))
    .build();

ScheduleId id = horae.schedule(report,
    Cron.expression("0 15 10 ? * MON-FRI").zone(ZoneId.of("Europe/Athens")),
    MisfirePolicy.FIRE_ONCE_NOW);

Handle handle = horae.handle(id);
handle.pause();
handle.resume();
handle.cancel();
```

Multi-node deployment uses the same API; only the `JobStore` changes:

```java
Horae horae = DefaultHorae.builder()
    .store(new JdbcJobStore(dataSource, JdbcDialect.POSTGRESQL))
    .clock(Clock.systemUTC())
    .executor(Executors.newVirtualThreadPerTaskExecutor())
    .build();
```

---

## 5. Execution model

1. A ticker asks the `JobStore` for claims due at or before `now`, in adaptive batches.
2. The store atomically claims each due schedule by setting `owner = instanceId` and
   `lease_until = now + leaseDuration`. Claims are guarded by a compare-and-set on the owner.
3. Each claim is submitted to a virtual-thread executor. The store is not held during execution.
4. On success/failure, the scheduler writes the outcome and the next fire time. Failures that
   need a retry are reclaimed immediately with a backoff-derived `nextFireAt`.
5. A heartbeat task renews leases for executions still running. If a node dies, leases expire
   and the recovery task reclaims them; the retry policy's `maxAttempts` bounds re-execution.
6. Every state transition is observable: Micrometer timers/counters and `JobListener` callbacks
   fire on the same event stream.

This design has no fixed worker pool and no single global mutex (semaphores bound global
and per-job concurrency without serialising all work). It has no `Date` arithmetic.

---

## 6. Risks / open questions

- **Correctness of leases:** a long GC pause can outlive a lease. Mitigate with generous
  leases, heartbeats, and an execution heartbeat that can be extended; document the tradeoff.
- **Exactly-once is impossible** without idempotent jobs. Horae guarantees at-most-once under
  normal operation and at-least-once after node failure. The only exactly-once scope is a
  database write committed inside a checkpoint transaction; external effects are not covered.
- **Spring Boot starter compatibility:** keep the core free of Spring; only the starter
  depends on it, so Horae works in plain Java too.
- **Migration from Quartz:** `QuartzBridge` adapts Quartz-shaped job classes without a
  compile-time dependency on Quartz. It is an adapter, not a drop-in `Scheduler` replacement.
- **Name collision:** "Horae" is used by other projects; check before publishing.
- **DOM/DOW semantics:** when both day-of-month and day-of-week are restricted, Horae
  applies AND (Unix-style), not Quartz's OR; use `?` for an unconstrained field.
- **Time is always injected.** No main-source path calls `Instant.now()`; the scheduler,
  management API, audit, outbox, quota gate and dashboard all accept a `java.time.Clock`,
  so tests can simulate leap-forward, rollback or multi-hour gaps deterministically.
- **The dashboard is a local debugging tool.** It is wired by `horae-ops` on loopback by
  default and requires a token on any non-loopback host; TLS and a real identity provider
  are the operator's responsibility.

---

## 7. Post-research additions

A source-level review of Quartz and a survey of JobRunr, db-scheduler, XXL-JOB,
ElasticJob, PowerJob, Spring Scheduling, Temporal, ShedLock, DBOS and Kestra
confirmed the direction above and added the following to the v1 contract:

- **Overflow-safe priority ordering.** Quartz compares priorities with
  `priority2 - priority1`, which overflows at the extremes. Horae uses a
  `reversed()` comparator; no negation of `Integer.MIN_VALUE`.
- **Tenant as a first-class identity field.** `JobId(group, name, tenant)` is
  persisted in the JDBC store and used as a metric tag, so multi-tenant services
  do not have to encode tenants into job names.
- **Idempotency key on every execution.**
  `{job}:{scheduledAtMillis}:{shard}:{attempt}` is passed to the job; `DurableDeduplicator`
  in `horae-core` can use it as a bounded, sweepable dedupe key.
- **Explicit overlap policy** (`ALLOW` / `FORBID` / `REPLACE`), replacing Quartz's
  boolean annotation. `FORBID` skips the new occurrence; `REPLACE` interrupts
  the running one.
- **Jittered retry variants.** `fixedWithJitter` and `exponentialWithJitter`
  use full jitter; deterministic variants remain the default for reproducibility.
- **Asynchronous listeners.** Listeners run on a separate virtual-thread
  executor, so a slow listener cannot block a job or hold its lease.
- **Observation hooks.** Every execution starts a Micrometer `Observation`,
  giving metrics and (when an OTel registry is configured) spans with job,
  tenant and schedule tags.
- **Release unknown definitions.** If a node claims work whose local definition
  map is not yet populated, it releases the claim instead of holding the lease
  until expiry.

### Control plane and scale — implemented

- Declarative persistent `JobSpec` / `ScheduleSpec` / `StoredSchedule` with a
  `DefinitionStore`, `JobHandlerRegistry` and `DeclarativeScheduler` loaded at startup and
  reconciled every five seconds, so changes reach already-running pods.
- `ManagementApi` with RBAC (`admin`/`operator`/`viewer`) and an append-only
  `AuditStore`; every allowed and denied action is recorded.
- Ordered `DueIndex` (O(log n + k)) replaces full scans in the in-memory store.
- Partitioned JDBC due index with round-robin claims and adaptive batch sizing.

### Research items — implemented

- Dead-letter queue with replay — `FailureStore`, `DeadLetterEntry`, `Horae.replay()`.
- Durable dedupe — `DurableDeduplicator` keyed by the execution idempotency key.
- Pluggable lock providers (Redis/S3/Kubernetes) — `LockProvider` SPI and implementations in
  `horae-extensions`. The core scheduler does not call this SPI; cluster coordination uses
  JDBC leases. These providers are for application-level critical sections.
- Flexible time windows with delivery jitter — `FlexibleWindow`.
- Transactional outbox — `OutboxStore` / `OutboxRelay` in `horae-ops`.
- DAG workflows and MapReduce fan-out — `horae-workflow`.
- Dashboard — embedded HTTP server in `horae-ops`.
- RabbitMQ/Kafka bridges — `EventPublisher` implementations in `horae-extensions`.
- Quartz job adapter (`QuartzBridge`) and job log shipping — `horae-core` / `horae-extensions` / `horae-ops`.

---

## 8. Event brokers — RabbitMQ / Kafka (bridges implemented, broker optional)

Brokers are not needed to schedule work, but they are how many microservice
estates already move failure and retry signals around. Horae should be able to
participate without making a broker mandatory.

| Broker pattern | What it gives | Horae integration idea |
|---|---|---|
| RabbitMQ delayed-message exchange (`x-delayed-message`) | Delay without a polling loop | Optional `SchedulePublisher` that hands fire times to a delay exchange; Horae remains the durable recorder |
| RabbitMQ TTL + dead-letter exchange | Retry tiers with poison-pill routing | A `FailureSink` bridge that publishes exhausted jobs to a DLX with `x-first-death-reason` |
| RabbitMQ quorum queues + consumer ack/nack/prefetch | Replicated queue state, explicit redelivery | Mirrors Horae's lease model; document the mapping rather than duplicate it |
| Kafka retry topics + dead-letter topic | Time-tiered retries without blocking the main topic | `FailureSink` publishes `{jobId, idempotencyKey, error, attempts}` to `horae.dlq` |
| Kafka compacted topic keyed by `scheduleId` | Durable schedule-state log | Optional event sourcing of schedule changes; the JDBC table stays the source of truth |
| Kafka transactional outbox | Business write and schedule event commit atomically | `OutboxStore` / `OutboxRelay` in `horae-ops`; avoids "business succeeded, schedule lost" |
| Kafka exactly-once / idempotent producer | No duplicate events from producer retries | Pairs with Horae's idempotency key; still requires idempotent job effects |

`EventPublisher` is the implemented SPI in `horae-api`; `FailureSink` and
`SchedulePublisher` below remain future ideas:

```java
public interface FailureSink {
    void publish(JobId jobId, ScheduleId scheduleId, String idempotencyKey,
                 String error, int attempts, Instant failedAt);
}

public interface SchedulePublisher {
    void publish(ScheduleEvent event);
}
```

**Why optional:** a broker adds an availability dependency and does not remove the
need for leases or idempotent jobs. Adopt it when a deployment already runs
RabbitMQ/Kafka and wants failures visible in the same operational plane as its
other events. Without a broker, `FailureStore` and `Horae.replay()` give the same
replay semantics with one fewer moving part.

