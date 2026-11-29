# Horae

![Horae logo](docs/assets/horae-logo.jpg)

> **Horae** — the hours. A scheduler for modern Java, built for services that scale sideways.

Horae is a clean-room scheduling library for Java 21 and Spring Boot 3.x. It keeps what made
Quartz useful — job/trigger separation, misfire policies, calendars, listeners, pluggable
persistence, clustered execution — and throws away what makes it painful: `Date`-based APIs,
exception soup, stringly-typed keys, reflection-instantiated jobs, a 734-line `JobStore`
SPI, copy-pasted SQL for every database, and configuration by properties file.

**Status:** working foundation. API is still evolving; nothing is published yet.

**Highlights:** persistent named calendars · fleet-wide quotas with priority-aware
admission · configurable backpressure · `Instant`-native API · virtual threads · clustered JDBC claiming
(`FOR UPDATE SKIP LOCKED`) · fenced leases + heartbeats · retries with optional full jitter ·
overlap policies · sharding · dead-letter queue with replay · durable checkpoints and
timers · transactional outbox · Redis/S3/Kubernetes locks · RabbitMQ/Kafka bridges ·
embedded dashboard · tenant-scoped metrics · Micrometer Observations ·
Spring Boot auto-configuration with `@HoraeJob`.

## See the dashboard

The optional `horae-ops` module starts an embedded dashboard when it is on the classpath.
The example app includes it, so from Git Bash on Windows:

```bash
cd horae
./gradlew :horae-examples:run
```

Open **http://127.0.0.1:8088/**. The example app stays alive until you press Ctrl+C.
It schedules a 5-second heartbeat plus a nightly cron job, so you will see two rows.
`GET /health` returns the live scheduler state, schedule count and dead-letter count.

Disable or move it with properties:

```properties
horae.ops.enabled=false      # do not start the dashboard
horae.ops.host=127.0.0.1     # keep this on loopback unless you add TLS + auth
horae.ops.port=8088          # 0 picks a free port
horae.ops.token=my-secret    # required when host is not loopback; UI asks for it
```

With a token, enter it in the field at the top of the page; the UI sends it as
`X-Horae-Token` on every request. The dashboard is a local debugging tool — do not
expose it to an untrusted network without TLS and a real identity provider.

## Modules

| Module | Purpose |
|---|---|
| `horae-api` | Public contract: immutable records, typed keys, schedules, `Horae` facade, narrow store SPI. Zero dependencies. |
| `horae-cron` | Strict, bounded Quartz-compatible cron parser on `Instant`/`ZoneId`. |
| `horae-core` | Scheduler engine: virtual threads, batched claiming, retries, backpressure, sharding, Micrometer metrics. |
| `horae-jdbc` | JDBC store with `FOR UPDATE SKIP LOCKED` claiming, leases, heartbeats and crash recovery. |
| `horae-spring-boot-starter` | Auto-configuration, `@HoraeJob`, properties, Actuator `/info`. |
| `horae-examples` | Runnable Spring Boot sample. |
| `horae-workflow` | DAG workflows, MapReduce fan-out, checkpoints, durable timers, continue-as-new. |
| `horae-extensions` | Redis/S3/Kubernetes locks, RabbitMQ/Kafka publishers, batching log sink. |
| `horae-ops` | **Optional.** Embedded dashboard, transactional outbox, job logs, config-as-code loader. Not on the classpath unless you add it. |

## Quick start (Spring Boot)

```java
@Component
class ExampleJobs {
    @HoraeJob(id = "heartbeat", fixedRate = "PT5S", maxAttempts = 3, retryDelay = "PT1S")
    public void heartbeat(JobExecutionContext context) {
        // called on a virtual thread
    }
}
```

Every current-time read goes through an injected `java.time.Clock` — scheduler, management
API, audit, outbox, quota gate and dashboard. Pass `Clock.fixed(...)` to simulate
"+5 hours" or travel backwards in tests; no main-source path calls `Instant.now()` directly.

```java
Horae horae = DefaultHorae.builder()
    .clock(Clock.fixed(Instant.parse("2026-01-01T10:00:00Z"), ZoneOffset.UTC))
    .build();
```

Configuration defaults (Spring Boot):

```properties
horae.tick-interval=100ms
horae.lease-duration=30s
horae.claim-batch-size=256
horae.max-concurrent-executions=10000
horae.max-pending-executions=100000
horae.default-tenant-quota=0
```

If a `DataSource` bean is present, schedules are persisted in `horae_schedule` and the
schema is created automatically. Without one, Horae uses an in-memory store.

## Plain Java

```java
Horae horae = DefaultHorae.builder()
    .store(new JdbcJobStore(dataSource, JdbcDialect.POSTGRESQL))
    .tickInterval(Duration.ofMillis(100))
    .claimBatchSize(512)
    .build();
horae.start();

JobDefinition job = JobDefinition.named("nightly-report")
    .running(context -> generateReport())
    .withRetry(RetryPolicy.exponential(Duration.ofSeconds(1), 5))
    .timeout(Duration.ofMinutes(10))
    .build();

ScheduleId id = horae.schedule(job,
    Cron.named("nightly", "0 15 10 ? * MON-FRI").zone("Europe/Athens"),
    MisfirePolicy.SKIP);
```

## Pagination

No management or dashboard endpoint returns an unbounded result set. Use
`Horae.list(PageRequest)`, `ManagementApi.listSchedules(actor, tenant, page)` and
`FailureStore.listDead(limit, offset)`; JDBC implementations push `LIMIT`/`OFFSET`
into SQL and return `COUNT(*)` for navigation. `PageRequest` caps `limit` at 1000
and rejects negative offsets. There is no unbounded listing API — `list(PageRequest)`
is the only way to read schedules; `count()` is a bounded `COUNT(*)`. The dashboard
accepts `?limit=&offset=` and returns `X-Total-Count`.

## Declarative control plane

Schedules can now live in the database and be managed without a code deploy:

```java
JobSpec job = new JobSpec(JobId.of("settle"), "settle-handler", JobData.of("region", "eu"),
    RetryPolicy.exponential(Duration.ofSeconds(1), 5), Duration.ofSeconds(30),
    1, OverlapPolicy.FORBID, 3, 7, List.of("holidays"));
StoredSchedule definition = new StoredSchedule(job,
    ScheduleSpec.cron(ScheduleId.of("nightly"), "0 0 3 * * ?", "Europe/Athens", MisfirePolicy.SKIP),
    true);

ScheduleId id = managementApi.create(Actor.system(), definition);
managementApi.pause(Actor.system(), id);
```

`JobHandlerRegistry` maps handler names to code (`@HoraeHandler` on a Spring bean
method), `DefinitionStore` persists definitions, and `DeclarativeScheduler` loads
them on every pod at startup and reconciles every 5 seconds, so create/update/delete
changes reach pods that were already running. `ManagementApi` enforces RBAC (admin/operator/viewer)
and writes every allowed and denied action to an `AuditStore`.

The dashboard is **optional**: it lives in `horae-ops`, which core and the Spring
starter do not depend on. Add the module only if you want the HTTP UI.

## Calendars, quotas and backpressure

```java
CalendarStore calendars = new JdbcCalendarStore(dataSource);
calendars.initializeSchema();
calendars.save(new CalendarDefinition("holidays", List.of(
    new CalendarRule.Holidays(Set.of(LocalDate.parse("2026-12-25"))))));

JobDefinition job = JobDefinition.named("payroll")
    .running(ctx -> runPayroll())
    .calendars("holidays", "business-hours")
    .build();

Horae horae = DefaultHorae.builder()
    .calendarStore(calendars)
    .executionGate(new DistributedQuotaGate(quotaStore, 100, Duration.ofMinutes(1)))
    .maxPendingExecutions(50_000)
    .build();
```

Named calendars suppress fire times (holidays, date ranges, business hours) and are
shared by every pod through the store. The execution gate enforces a fleet-wide
per-tenant quota; denied work is rescheduled rather than lost. Claims are ordered by
priority and admitted FIFO, so a noisy low-priority tenant cannot starve critical jobs.

## Extended features

```java
// DAG workflow with checkpointed steps
WorkflowDefinition wf = WorkflowDefinition.named("settle")
    .step("fetch", ctx -> fetch())
    .step("charge", Set.of("fetch"), ctx -> charge(ctx.result("fetch", String.class)))
    .step("notify", Set.of("charge"), ctx -> notify(ctx.result("charge", String.class)))
    .build();
WorkflowResult result = new WorkflowEngine(checkpointStore).execute(wf, "settle-1");

// Flexible delivery window spreads a fleet's firings
Schedule windowed = FlexibleWindow.withFlexibleWindow(
    Cron.named("hourly", "0 0 * * * ?"), Duration.ofMinutes(5));

// Dead-letter inspection and replay
horaeFailureStore.listDead().forEach(d -> horae.replay(d.deadId(), Instant.now()));
```

`horae-ops` provides `OpsDashboard` (JDK-only HTTP server, `/api/schedules`,
`/api/dead-letters`, replay endpoint), `JdbcOutboxStore`/`OutboxRelay`,
`JobLogStore`, and `ScheduleConfigLoader` for JSON config-as-code.

## Design

The full rationale — what was kept from Quartz, what was deliberately broken, and the
execution model — is in [DESIGN.md](DESIGN.md). Competitor notes are in
[docs/competitive-analysis.md](docs/competitive-analysis.md), pod-fleet behaviour
is in [docs/kubernetes.md](docs/kubernetes.md), and tracing/Jaeger setup is in
[docs/tracing.md](docs/tracing.md).

## Build and test

```bash
bash scripts/verify-wrapper.sh   # optional: verify pinned Gradle checksums
./gradlew build                  # or ./gradlew.bat build on Windows
./gradlew test                   # tests only
./gradlew jacocoTestReport       # coverage HTML in */build/reports/jacoco/test/html
./gradlew checkstyleMain checkstyleTest  # style gate, also part of `build`
```

Checkstyle is configured in `config/checkstyle/checkstyle.xml`: 140-character lines,
no tabs, no unused/star imports, braces on all `if`s, and a 200-line method cap.
`FileLength` caps every Java source file at 500 lines, including tests. The engine
and the JDBC store were split into focused collaborators to satisfy it; a file that
grows past the cap fails `checkstyleMain`/`checkstyleTest` and therefore `build`.

Requires JDK 21. Gradle 8.12.1 comes from the wrapper. Its JAR is the official 8.12.1
artifact (SHA-256 `2db75c40…8848046`) and `gradle-wrapper.properties` pins
`distributionSha256Sum`, so `./gradlew` refuses a tampered download. Official
checksums: https://gradle.org/release-checksums/. JaCoCo reports are generated
alongside tests (`build/reports/jacoco/test/html/index.html`), currently ~79% instruction
coverage across tested modules. Pure data carriers and Spring wiring are excluded from
the denominator; see `jacocoExcludes` in the root `build.gradle`. Current test suite: cron parser,
scheduler engine (retry, misfire, sharding, pause/cancel, multi-node non-double-fire), JDBC
store (claim, complete, pause/resume, lease recovery), and Spring Boot auto-configuration.

## Failure handling

Every attempt is recorded. A `FailureClassifier` turns a failure into `Retry`, `FailFast`
or `DeadLetter`; exhausted retries land in a `FailureStore` with a reason code
(`MAX_ATTEMPTS`, `FATAL`, `DEAD_LETTER`, `POISON`) and a retention deadline. `Horae.replay(deadId, notBefore)`
re-arms the schedule with a fresh attempt budget and keeps the original idempotency key.
JDBC deployments get `JdbcFailureStore` automatically through the starter.

```java
JobDefinition job = JobDefinition.named("payment-sync")
    .running(ctx -> callPaymentProvider())
    .withRetry(RetryPolicy.exponentialWithJitter(Duration.ofSeconds(1),
            Duration.ofMinutes(5), 8))
    .build();

var dead = horaeFailureStore.listDead();
horae.replay(dead.get(0).deadId(), Instant.now());
```

## Tradeoffs

- At-most-once during normal operation, at-least-once after a node failure. Idempotent jobs
  are still the caller's responsibility; exactly-once applies only to DB writes committed
  inside a checkpoint transaction.
- A long GC pause can outlive a lease. Heartbeats and configurable lease durations shrink
  the window but cannot eliminate it. Every completion is fenced by execution id, so a stale
  worker cannot overwrite a recovered run.
- Job timeouts are cooperative: the worker thread is interrupted. A job that swallows
  `InterruptedException` can keep running until it finishes; write jobs that honour interrupts.
- Cron years are bounded to 1970-2299 — deliberately, to prevent unbounded set expansion.
  Non-existent local times at DST spring-forward are skipped; repeated times at fall-back
  fire once.

## License

Apache 2.0. See [LICENSE](LICENSE).
