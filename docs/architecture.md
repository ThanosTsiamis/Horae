# Layering and structure

Horae is a library, not a Spring MVC application, so it does not use
`@Controller`/`@Service`/`@Repository` stereotypes. The dependency direction is
enforced by module boundaries instead, and it follows the same layering:

```
Controller / adapter   OpsDashboard, HoraeInfoContributor, Spring registrar
        |
Application service    DefaultHorae, DefaultManagementApi, DeclarativeScheduler,
        |               OutboxRelay, DefaultOpsService
        |
Domain / entities      records in horae-api: JobId, JobSpec, ScheduleSpec,
        |               StoredSchedule, ScheduleSnapshot, DeadLetterEntry, Page
        |
Repository SPI         JobStore, FailureStore, DefinitionStore, AuditStore,
        |               CalendarStore, QuotaStore, OutboxStore
        |
Adapters               InMemory* implementations, Jdbc* implementations,
                        Redis/S3/Kubernetes locks, RabbitMQ/Kafka publishers
```

## Package map inside `horae-api`

`horae-api` is a closed vocabulary, not a dumping ground. It uses **package by feature**
(the same shape Quartz and Spring use): a cohesive root package for the core types,
one subpackage per feature.

| Package | Files | Contains |
|---|---:|---|
| `api` | 24 | Identity (`JobId`, `ScheduleId`), executable definitions (`Job`, `JobDefinition`, `JobData`), policies (`Schedule`, `RetryPolicy`, `MisfirePolicy`, `OverlapPolicy`), `Horae`, `Handle` and read models. |
| `api.spi` | 12 | Provider interfaces implemented by adapters: `JobStore`, `FailureStore`, `EventPublisher`, `LockProvider`, `LogSink`, … |
| `api.control` | 11 | Declarative control plane: `JobSpec`, `ScheduleSpec`, `StoredSchedule`, `ManagementApi`, `Actor`, `RbacPolicy`, audit. |
| `api.failure` | 7 | Attempt history, dead letters, `FailureClassifier`, `FailureDisposition`, replay. |
| `api.cal` | 3 | Named exclusion calendars and their rules. |

The root stays flat on purpose: `java.time` keeps ~30 related types in one package for
the same reason. Splitting identity, policies and read models into three more packages
would multiply imports in every consumer without changing a single behaviour. Each
package above has a `package-info.java` explaining its boundary.

## Rules

1. **Controllers never touch a store.** `OpsDashboard` depends only on `OpsService`.
   It receives `ScheduleSnapshot`, `DeadLetterEntry` and `HealthStatus` read models
   and turns them into JSON/HTML. All store calls are in `DefaultOpsService`.
2. **Entities are immutable records.** No JPA entities, setters or mutable collections
   leak across module boundaries. The JDBC adapters map rows into those records.
3. **Services own transactions and policy.** RBAC checks, auditing, misfire decisions,
   retry classification and pagination limits live in services, not in the dashboard
   or in the stores.
4. **Repositories are narrow SPIs.** Each method maps to one atomic SQL statement or
   one in-memory state transition. No business logic in adapters.
5. **Naming:** interface `X` with `DefaultX` implementation (`ManagementApi` /
   `DefaultManagementApi`, `OpsService` / `DefaultOpsService`, `JobStore` /
   `JdbcJobStore`). This is the library equivalent of `X`/`XImpl`.
6. **Optional infrastructure is a separate module.** The dashboard lives in
   `horae-ops`; neither `horae-core` nor the Spring starter depends on it.

## Why no JPA

Horae's "entities" are immutable value records, and its repositories are SPIs
because the same contract must work with in-memory, JDBC, Redis and broker-backed
implementations. JPA would couple the domain to one persistence model and make the
in-memory and clustered paths diverge.

## Adding a new controller

Depend on a service interface, return `Page<T>` for lists, and let the service own
authorization and audit. Do not inject `JobStore`, `FailureStore` or a `DataSource`
into a controller.
