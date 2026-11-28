package io.github.thanostsiamis.horae.core;

import io.github.thanostsiamis.horae.api.JobListener;
import io.github.thanostsiamis.horae.api.cal.CalendarStore;
import io.github.thanostsiamis.horae.api.spi.JobStore;
import io.github.thanostsiamis.horae.api.spi.TraceContextProvider;
import io.github.thanostsiamis.horae.api.failure.FailureClassifier;
import io.github.thanostsiamis.horae.api.failure.FailureStore;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import io.micrometer.observation.ObservationRegistry;
import java.time.Clock;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

/** Builder for a scheduler node. Kept separate so DefaultHorae stays small. */
public final class DefaultHoraeBuilder {
    JobStore store = new InMemoryJobStore();
    Clock clock = Clock.systemUTC();
    ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor();
    MeterRegistry meterRegistry = new SimpleMeterRegistry();
    ObservationRegistry observationRegistry = ObservationRegistry.NOOP;
    FailureStore failureStore = new InMemoryFailureStore();
    CalendarStore calendarStore = new InMemoryCalendarStore();
    FailureClassifier classifier;
    Duration dlqRetention = Duration.ofDays(7);
    Duration shutdownTimeout = Duration.ofSeconds(30);
    ExecutionGate executionGate = tenant -> true;
    int maxPendingExecutions = 100_000;
    int maxClaimBatchSize = 4096;
    int partitions = 16;
    TraceContextProvider traceContextProvider = TraceContextProvider.none();
    final List<JobListener> listeners = new ArrayList<>();
    Duration leaseDuration = Duration.ofSeconds(30);
    Duration tickInterval = Duration.ofMillis(100);
    Duration misfireThreshold = Duration.ofSeconds(1);
    int claimBatchSize = 256;
    int maxConcurrentExecutions = 10_000;

    public DefaultHoraeBuilder store(JobStore store) {
        this.store = store;
        return this;
    }

    public DefaultHoraeBuilder clock(Clock clock) {
        this.clock = clock;
        return this;
    }

    public DefaultHoraeBuilder executor(ExecutorService executor) {
        this.executor = executor;
        return this;
    }

    public DefaultHoraeBuilder meterRegistry(MeterRegistry meterRegistry) {
        this.meterRegistry = meterRegistry;
        return this;
    }

    public DefaultHoraeBuilder observations(ObservationRegistry observationRegistry) {
        this.observationRegistry = observationRegistry;
        return this;
    }

    public DefaultHoraeBuilder calendarStore(CalendarStore calendarStore) {
        this.calendarStore = calendarStore;
        return this;
    }

    public DefaultHoraeBuilder failureStore(FailureStore failureStore) {
        this.failureStore = failureStore;
        return this;
    }

    public DefaultHoraeBuilder classifier(FailureClassifier classifier) {
        this.classifier = classifier;
        return this;
    }

    public DefaultHoraeBuilder dlqRetention(Duration dlqRetention) {
        this.dlqRetention = dlqRetention;
        return this;
    }

    public DefaultHoraeBuilder executionGate(ExecutionGate executionGate) {
        this.executionGate = executionGate;
        return this;
    }

    public DefaultHoraeBuilder traceContextProvider(TraceContextProvider traceContextProvider) {
        this.traceContextProvider = traceContextProvider;
        return this;
    }

    public DefaultHoraeBuilder maxClaimBatchSize(int maxClaimBatchSize) {
        this.maxClaimBatchSize = maxClaimBatchSize;
        return this;
    }

    public DefaultHoraeBuilder partitions(int partitions) {
        this.partitions = partitions;
        return this;
    }

    public DefaultHoraeBuilder maxPendingExecutions(int maxPendingExecutions) {
        this.maxPendingExecutions = maxPendingExecutions;
        return this;
    }

    public DefaultHoraeBuilder shutdownTimeout(Duration shutdownTimeout) {
        this.shutdownTimeout = shutdownTimeout;
        return this;
    }

    public DefaultHoraeBuilder listener(JobListener listener) {
        this.listeners.add(listener);
        return this;
    }

    public DefaultHoraeBuilder listeners(Collection<JobListener> listeners) {
        this.listeners.addAll(listeners);
        return this;
    }

    public DefaultHoraeBuilder leaseDuration(Duration leaseDuration) {
        this.leaseDuration = leaseDuration;
        return this;
    }

    public DefaultHoraeBuilder tickInterval(Duration tickInterval) {
        this.tickInterval = tickInterval;
        return this;
    }

    public DefaultHoraeBuilder misfireThreshold(Duration misfireThreshold) {
        this.misfireThreshold = misfireThreshold;
        return this;
    }

    public DefaultHoraeBuilder claimBatchSize(int claimBatchSize) {
        this.claimBatchSize = claimBatchSize;
        return this;
    }

    public DefaultHoraeBuilder maxConcurrentExecutions(int maxConcurrentExecutions) {
        this.maxConcurrentExecutions = maxConcurrentExecutions;
        return this;
    }

    public DefaultHorae build() {
        return new DefaultHorae(this);
    }
}
