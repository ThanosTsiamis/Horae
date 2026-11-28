# Running Horae in a pod fleet

Horae has no leader. Every pod can claim work; the database (or other shared
`JobStore`) decides who owns each schedule for a bounded lease. Pod churn is
therefore normal operation, not an exceptional case.

## What happens when pods scale up or down

| Event | Behaviour |
|---|---|
| Pod starts | Registers its `@HoraeJob` definitions with `registerIfAbsent`. A duplicate registration is harmless; the local definition map is still populated so the pod can execute work it claims. |
| Pod claims work | A short transaction locks due rows with `FOR UPDATE SKIP LOCKED`, sets `owner` and `execution_id`, and persists the attempt counter. Other pods cannot claim the same row while the lease is valid. |
| Pod is slow or paused | Heartbeats renew the lease while the task runs. If heartbeats stop, the lease expires and another pod recovers the work; completion from the old execution is fenced out by `execution_id`. |
| Pod receives SIGTERM | `close()` stops claiming, waits up to `horae.shutdown-timeout` for in-flight jobs while renewing leases, then releases all leases held by that instance so another pod can claim immediately. |
| Pod dies without shutdown | Work becomes claimable after `horae.lease-duration`; the recovery consumes an attempt. After `maxAttempts`, the job is dead-lettered instead of retrying forever. |
| Scale to zero | Nothing fires. On the next start, misfire policies decide: `SKIP` jumps to the next future time, `FIRE_ONCE_NOW` runs once, `CATCH_UP` replays a bounded number of missed occurrences. |
| Rolling deploy | Old and new pods coexist. Both register the same schedule IDs; definitions are compared by job identity (group/name/tenant). Jobs claimed by an old pod complete under the old code until its lease ends. |

## Recommended configuration

```yaml
horae:
  tick-interval: 100ms
  lease-duration: 30s
  misfire-threshold: 1s
  shutdown-timeout: 25s
  jdbc:
    initialize-schema: false     # run migrations in CI instead
    dialect: auto
```

The Spring Boot starter registers a `SmartLifecycle` for Horae, so
`spring.lifecycle.timeout-per-shutdown-phase` governs the drain. Set it **larger**
than `horae.shutdown-timeout`, otherwise Spring may cancel shutdown before Horae
finishes draining. If jobs exceed the shutdown timeout, Horae interrupts them
and releases their leases — another pod will retry, so **jobs must be
idempotent** and should honour `InterruptedException`.

## Things that still need care

- **Clock skew:** lease deadlines are evaluated with the claiming pod's `Clock`.
  Keep node clocks synced (NTP); large skew can shorten or extend failover.
- **Exactly-once is impossible:** lease recovery and replay re-run work. Use the
  `JobExecutionContext.idempotencyKey()` for external side effects. DB writes
  committed through a checkpoint can be exactly-once.
- **Mixed versions:** a rolling deploy can run old and new job code concurrently.
  Avoid incompatible payload schema changes across releases, or gate new
  behaviour behind a feature flag.
- **In-memory store:** never use `InMemoryJobStore` across pods — it is not
  shared. The Spring starter selects JDBC automatically when a `DataSource` exists.
- **Long jobs:** with virtual threads a job can run for hours, but its lease must
  be renewed. Heartbeats do that; set `lease-duration` generously and keep jobs
  interruption-friendly.

## Observability during churn

- `horae.active.executions` — gauge of in-flight work on this pod.
- `horae.executions.retries`, `horae.deadletters{reason}` — retry and terminal-failure counts.
- `horae.shutdown.forced` — incremented when the shutdown timeout expired.
- `horae.catchup.budget.exceeded` — a pod could not advance a backlog within its CPU budget.
- Micrometer `Observation` `horae.job` carries job, tenant and schedule tags and
  becomes a trace span when an OpenTelemetry registry is present.
