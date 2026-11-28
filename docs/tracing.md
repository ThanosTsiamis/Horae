# Tracing Horae (Jaeger, Tempo, any OTLP backend)

Horae is **not** coupled to Jaeger. It emits W3C trace context and Micrometer
`Observation` events; the exporter decides where spans go. Jaeger, Grafana Tempo
and most vendors accept OTLP.

## What Horae records

- `TraceContext(traceId, spanId, traceFlags)` is captured when a schedule is
  registered, carried into `JobExecutionContext`, and written to attempt history
  and dead-letter rows.
- Every execution starts a Micrometer `Observation` named `horae.job` with tags
  `job`, `tenant`, `schedule`, `executionId` and `traceId`.
- Spring Boot auto-configuration forwards Observations to OpenTelemetry when the
  tracing bridge and an exporter are on the classpath.

## Minimal Spring Boot setup for Jaeger

```groovy
dependencies {
    implementation 'io.micrometer:micrometer-tracing-bridge-otel'
    implementation 'io.opentelemetry:opentelemetry-exporter-otlp'
    implementation project(':horae-extensions')
}
```

```properties
management.tracing.sampling.probability=1.0
management.otlp.tracing.endpoint=http://localhost:4318/v1/traces
horae.tick-interval=100ms
```

Register the provider so the scheduling request's trace becomes the job's parent:

```java
@Bean
TraceContextProvider horaeTraceContextProvider() {
    return new OpenTelemetryTraceContextProvider();
}
```

Then pass it into the scheduler:

```java
DefaultHorae horae = DefaultHorae.builder()
    .traceContextProvider(provider)
    .build();
```

The Spring starter picks up a `TraceContextProvider` bean automatically if you add
one — expose it as a bean and it will be injected into the `DefaultHorae` bean.

## What this does not do

- Horae does not create spans for downstream HTTP calls made by your job; use the
  OpenTelemetry Java agent or instrumentation for that.
- A trace id on a dead-letter row is a correlation key, not a replay token.
- Sampling is controlled by your tracing configuration, not by Horae.
