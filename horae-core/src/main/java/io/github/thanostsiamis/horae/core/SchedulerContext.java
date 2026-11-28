package io.github.thanostsiamis.horae.core;

import io.github.thanostsiamis.horae.api.JobId;
import io.github.thanostsiamis.horae.api.JobListener;
import io.github.thanostsiamis.horae.api.ScheduleId;
import io.github.thanostsiamis.horae.api.TraceContext;
import io.github.thanostsiamis.horae.api.cal.CalendarStore;
import io.github.thanostsiamis.horae.api.spi.JobStore;
import io.github.thanostsiamis.horae.api.spi.Registration;
import io.github.thanostsiamis.horae.api.spi.TraceContextProvider;
import io.github.thanostsiamis.horae.api.failure.FailureClassifier;
import io.github.thanostsiamis.horae.api.failure.FailureStore;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.observation.ObservationRegistry;
import java.time.Clock;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;

/**
 * Shared, immutable configuration plus the state both the facade and the executor need.
 * Package-private by design: nothing here is part of the public Horae API.
 */
final class SchedulerContext {
    final JobStore store;
    final Clock clock;
    final ExecutorService executor;
    final ScheduledExecutorService ticker = Executors.newScheduledThreadPool(2, Thread.ofVirtual().factory());
    final MeterRegistry meterRegistry;
    final ObservationRegistry observationRegistry;
    final List<JobListener> listeners;
    final Duration leaseDuration;
    final Duration tickInterval;
    final Duration misfireThreshold;
    final int claimBatchSize;
    final CalendarStore calendarStore;
    final FailureStore failureStore;
    final FailureClassifier classifier;
    final Duration dlqRetention;
    final ExecutionGate executionGate;
    final TraceContextProvider traceContextProvider;

    final ConcurrentHashMap<ScheduleId, Registration> registrations = new ConcurrentHashMap<>();
    final ConcurrentHashMap<ScheduleId, TraceContext> scheduleTraces = new ConcurrentHashMap<>();
    final ConcurrentHashMap<JobId, Meters> meters = new ConcurrentHashMap<>();

    SchedulerContext(JobStore store, Clock clock, ExecutorService executor,
                     MeterRegistry meterRegistry, ObservationRegistry observationRegistry,
                     List<JobListener> listeners, Duration leaseDuration, Duration tickInterval,
                     Duration misfireThreshold, int claimBatchSize, CalendarStore calendarStore,
                     FailureStore failureStore, FailureClassifier classifier, Duration dlqRetention,
                     ExecutionGate executionGate, TraceContextProvider traceContextProvider) {
        this.store = store;
        this.clock = clock;
        this.executor = executor;
        this.meterRegistry = meterRegistry;
        this.observationRegistry = observationRegistry;
        this.listeners = listeners;
        this.leaseDuration = leaseDuration;
        this.tickInterval = tickInterval;
        this.misfireThreshold = misfireThreshold;
        this.claimBatchSize = claimBatchSize;
        this.calendarStore = calendarStore;
        this.failureStore = failureStore;
        this.classifier = classifier;
        this.dlqRetention = dlqRetention;
        this.executionGate = executionGate;
        this.traceContextProvider = traceContextProvider;
    }
}
