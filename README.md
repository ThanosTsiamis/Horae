# Horae

> **Horae** — the hours. A scheduler for modern Java, built for services that scale sideways.

Horae is a clean-room scheduling library for Java 21 and Spring Boot 3.x. It keeps what made
Quartz useful — job/trigger separation, misfire policies, calendars, listeners, pluggable
persistence, clustered execution — and throws away what makes it painful: `Date`-based APIs,
exception soup, stringly-typed keys, reflection-instantiated jobs, a 734-line `JobStore`
SPI, copy-pasted SQL for every database, and configuration by properties file.

**Status:** early design + foundation. API is not stable yet. Nothing here is published.

## Modules

| Module | Purpose |
|---|---|
| `horae-api` | Public contract: immutable job definitions, typed keys, schedules, `Horae` facade, SPIs. Zero dependencies. |
| `horae-cron` | Strict, bounded cron parser and next-fire-time calculation on `Instant`/`ZoneId`. |
| `horae-core` | Scheduler engine: virtual-thread execution, in-memory store, retry/backoff, listeners, Micrometer metrics. |
| `horae-jdbc` | JDBC job store with lease-based claiming (`FOR UPDATE SKIP LOCKED` where supported), heartbeats, recovery. |
| `horae-spring-boot-starter` | Auto-configuration, `@HoraeJob` bean methods, `HoraeProperties`, Actuator integration. |
| `horae-examples` | Runnable Spring Boot sample. |

## Design principles

1. **Immutable by default.** Definitions are records; nothing mutates after registration.
2. **`Instant`, not `Date`.** Time zones are explicit and belong to the schedule, not the JVM default.
3. **No checked exceptions.** One `HoraeException` hierarchy, with a cause and an error code.
4. **Typed identity.** `JobId`/`ScheduleId` records instead of free-form `(name, group)` strings.
5. **Functions, not reflection.** A job is a lambda or a Spring bean; no mandatory no-arg constructor.
6. **Small SPIs.** `JobStore` has a handful of methods, not dozens.
7. **Cloud-native by construction.** Lease-based ownership, virtual threads, Micrometer metrics, env-driven config.
8. **Fail loudly.** Invalid cron, impossible misfire policies, unsafe year ranges are rejected at build time.

A full rationale — including what Horae deliberately does *not* copy from Quartz — is in
[DESIGN.md](DESIGN.md).

## Build

```bash
./gradlew build
```

Requires JDK 21. Gradle 8.12.1 is provided by the wrapper.

## License

Apache 2.0. See [LICENSE](LICENSE).
