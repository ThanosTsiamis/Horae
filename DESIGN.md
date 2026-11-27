# Horae — design rationale

## Why another scheduler?

Quartz is a solid piece of engineering that has aged in places. The problem is not that it is
bad software; it is that its contracts were frozen in a different era of Java. Horae keeps the
semantics that users actually depend on and rewrites the contracts around them.

This document is the working design contract for the implementation.

---

## 1. What Horae keeps from Quartz

| Quartz concept | Kept as | Why it is worth keeping |
|---|---|---|
| `Job` / `Trigger` separation | `JobDefinition` + `Schedule` | Lets one job be scheduled many ways and one schedule target many jobs. Still the right model. |
| Job groups / trigger groups | `JobId.named(group, name)` | Needed for bulk pause/resume and for namespace separation in shared stores. |
| Simple / cron / calendar schedules | `Schedule` sealed interface with `Once`, `AtFixedRate`, `Cron` | Covers virtually all real workloads. |
| Misfire instructions | `MisfirePolicy` enum | What to do after a pause/OOM/deploy is a real decision users must make explicitly. |
| Calendars (holiday exclusions) | `ExclusionCalendar` | Indispensable for business-day jobs. |
| Listeners | `JobListener` with default methods | Observability and cross-cutting hooks without polluting job code. |
| Pluggable job store | `JobStore` SPI | In-memory for tests, JDBC for production, more backends later. |
| Clustering / failover | Lease-based claiming in `JdbcJobStore` | Multiple nodes must never double-fire a job. |
| Priority | `priority` on `JobDefinition` | Needed when the executor is saturated. |
| `DurableJob` / `StatefulJob` distinctions | `disallowConcurrentExecution` flag | Prevents overlapping runs without the annotation magic. |
| Built-in jobs | `horae-jobs` (planned) | Email/file/HTTP jobs are useful, but they belong in a separate module. |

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
| `JobStore` is a ~734-line interface with 40+ methods | `JobStore` is a narrow SPI: `register`, `unregister`, `claimDue`, `complete`, `heartbeat`, `recoverExpired`, `close`. |
| Cron parser uses `Date`, `Calendar` rollover and a `TreeSet` year expansion that can be unbounded (CVE-style DoS fixed locally in `fix/cron-year-range-dos`) | Bounded fields validated at parse time; fire times computed via `ZonedDateTime` with no mutable global state. Year explicitly capped. |
| Clustering relies on DB-specific lock SQL copied across 7 dialects and a "cluster check-in" failure that can mark nodes dead | Lease + heartbeat ownership, `SELECT ... FOR UPDATE SKIP LOCKED` where the DB supports it, graceful fallback with vendor-specific SQL injected via a `Dialect` strategy. |
| Configuration via `quartz.properties`, string keys, string values, reflection-loaded classes | Java config and Spring Boot `@ConfigurationProperties`; enums and types, not strings. |
| Misfire handling is a trigger subclass zoo (`SimpleTrigger.MISFIRE_INSTRUCTION_...`) | One `MisfirePolicy` enum interpreted by the scheduler. |
| `QuartzSchedulerThread` polls with `Thread.sleep`, thread pools are fixed-size | `ScheduledExecutorService` tick + virtual-thread-per-job executor. No fixed worker pool to tune. |
| No first-class retries, backoff, timeout, or idempotency | `RetryPolicy`, `ExecutionPolicy.timeout`, and `JobId`-based dedupe are part of the core contract. |
| No metrics/tracing hooks | Micrometer `MeterRegistry` + Observation hooks in core; Spring Boot Actuator auto-configures them. |
| Singleton `Scheduler` factory magic (`StdSchedulerFactory`) | `Horae` is constructed explicitly with a store, a clock, and an executor — trivially testable. |

---

## 3. Ideas borrowed from competitors

Research notes on the competitive landscape are tracked in `docs/competitive-analysis.md`.
The features worth stealing, in priority order:

### Must have for v1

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

### Nice to have after v1

- **Temporal:** durable execution / workflow state for long-running jobs.
- **ElasticJob:** sharding — same job executed over disjoint slices of data across nodes.
- **PowerJob:** dynamic console/UI, workflow DAGs, log shipping.
- **Hangfire/Sidekiq:** dashboards and a dead-letter queue with replay.
- **AWS EventBridge:** multi-tenant event routing; useful if Horae grows an event bus.

---

## 4. Proposed API sketch

This is the target API, not yet the final implemented one. It is here so implementation can
be checked against it.

```java
JobDefinition report = JobDefinition.named("nightly-report")
    .running(context -> { /* work */ })
    .withRetry(RetryPolicy.exponential(Duration.ofSeconds(1), 5))
    .timeout(Duration.ofMinutes(10))
    .build();

ScheduleId id = horae.schedule(report,
    Cron.expression("0 15 10 ? * MON-FRI").zone(ZoneId.of("Europe/Athens")),
    MisfirePolicy.RUN_ONCE);

Handle handle = horae.handle(id);
handle.pause();
handle.resume();
handle.cancel();
```

Multi-node deployment uses the same API; only the `JobStore` changes:

```java
Horae horae = Horae.builder()
    .store(new JdbcJobStore(dataSource, new PostgresDialect()))
    .clock(Clock.systemUTC())
    .executor(Executors.newVirtualThreadPerTaskExecutor())
    .build();
```

---

## 5. Execution model

1. A ticker (single-threaded, cheap) asks the `JobStore` for claims due before `now + lookahead`.
2. The store atomically claims each due schedule by setting `owner = instanceId` and
   `lease_until = now + leaseDuration`. Claims are guarded by a compare-and-set on the owner.
3. Each claim is submitted to a virtual-thread executor. The store is not held during execution.
4. On success/failure, the scheduler writes the outcome and the next fire time. Failures that
   need a retry are reclaimed immediately with a backoff-derived `nextFireAt`.
5. A heartbeat task renews leases for executions still running. If a node dies, leases expire
   and the recovery task reclaims them; a run count prevents infinite re-execution.
6. Every state transition is observable: Micrometer timers/counters and `JobListener` callbacks
   fire on the same event stream.

This design has no fixed worker pool, no daemon thread that can die silently, no global lock,
and no `Date` arithmetic.

---

## 6. Risks / open questions

- **Correctness of leases:** a long GC pause can outlive a lease. Mitigate with generous
  leases, heartbeats, and an execution heartbeat that can be extended; document the tradeoff.
- **Exactly-once is impossible** without idempotent jobs. Horae guarantees at-most-once under
  normal operation and at-least-once after node failure; document it plainly.
- **Spring Boot starter compatibility:** keep the core free of Spring; only the starter
  depends on it, so Horae works in plain Java too.
- **Migration from Quartz:** a `quartz-bridge` module may be worth adding later for users who
  want to move gradually. Not in v1.
- **Name collision:** "Horae" is used by other projects; check before publishing.
