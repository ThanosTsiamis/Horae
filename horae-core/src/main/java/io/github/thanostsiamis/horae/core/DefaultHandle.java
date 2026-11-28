package io.github.thanostsiamis.horae.core;

import io.github.thanostsiamis.horae.api.Handle;
import io.github.thanostsiamis.horae.api.ScheduleId;
import io.github.thanostsiamis.horae.api.ScheduleSnapshot;
import io.github.thanostsiamis.horae.api.spi.JobStore;

import java.time.Clock;
import java.time.Instant;

final class DefaultHandle implements Handle {

    private final JobStore store;
    private final ScheduleId id;
    private final java.time.Clock clock;

    DefaultHandle(JobStore store, ScheduleId id, Clock clock) {
        this.store = store;
        this.id = id;
        this.clock = clock;
    }

    @Override
    public ScheduleId id() {
        return id;
    }

    @Override
    public void pause() {
        store.pause(id);
    }

    @Override
    public void resume() {
        store.resume(id);
    }

    @Override
    public void cancel() {
        store.unregister(id);
    }

    @Override
    public void triggerNow() {
        store.triggerNow(id, clock.instant());
    }

    @Override
    public ScheduleSnapshot info() {
        return store.state(id);
    }
}
