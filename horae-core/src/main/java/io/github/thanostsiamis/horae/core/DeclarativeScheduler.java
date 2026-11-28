package io.github.thanostsiamis.horae.core;

import io.github.thanostsiamis.horae.api.Horae;
import io.github.thanostsiamis.horae.api.HoraeException;
import io.github.thanostsiamis.horae.api.Job;
import io.github.thanostsiamis.horae.api.MisfirePolicy;
import io.github.thanostsiamis.horae.api.Schedule;
import io.github.thanostsiamis.horae.api.ScheduleId;
import io.github.thanostsiamis.horae.api.control.DefinitionStore;
import io.github.thanostsiamis.horae.api.control.JobHandlerRegistry;
import io.github.thanostsiamis.horae.api.control.ScheduleSpec;
import io.github.thanostsiamis.horae.api.control.StoredSchedule;
import io.github.thanostsiamis.horae.cron.Cron;

import java.time.ZoneId;
import java.util.Map;
import java.util.List;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Loads persistent schedule declarations and activates them on this node.
 * Definitions live in a store, handlers in a registry: neither requires a redeploy.
 */
public final class DeclarativeScheduler {

    private final Horae horae;
    private final DefinitionStore definitions;
    private final JobHandlerRegistry handlers;
    private final Map<ScheduleId, ScheduleId> activated = new ConcurrentHashMap<>();
    private final java.util.concurrent.ScheduledExecutorService refresher =
            java.util.concurrent.Executors.newSingleThreadScheduledExecutor(
                    Thread.ofVirtual().factory());

    public DeclarativeScheduler(Horae horae, DefinitionStore definitions, JobHandlerRegistry handlers) {
        this.horae = horae;
        this.definitions = definitions;
        this.handlers = handlers;
    }

    /** Starts the local reconciler so control-plane changes reach an already-running pod. */
    public void start() {
        loadAll();
        refresher.scheduleAtFixedRate(this::refreshSafely, 5, 5, java.util.concurrent.TimeUnit.SECONDS);
    }

    /** Reconciles local activations with the shared definition store. */
    public int refresh() {
        List<StoredSchedule> all = definitions.list();
        java.util.Set<ScheduleId> desired = all.stream()
                .filter(StoredSchedule::enabled)
                .map(definition -> definition.schedule().id())
                .collect(java.util.stream.Collectors.toSet());
        for (ScheduleId id : new java.util.ArrayList<>(activated.keySet())) {
            if (!desired.contains(id)) {
                try {
                    horae.handle(activated.get(id)).cancel();
                } catch (HoraeException ignored) {
                    // already gone
                }
                activated.remove(id);
            }
        }
        int added = 0;
        for (StoredSchedule definition : all) {
            ScheduleId id = definition.schedule().id();
            if (definition.enabled() && !activated.containsKey(id)) {
                try {
                    activated.put(id, activate(definition));
                    added++;
                } catch (HoraeException ignored) {
                    // handler not deployed on this pod yet; retry on the next refresh
                }
            }
        }
        return added;
    }

    private void refreshSafely() {
        try {
            refresh();
        } catch (RuntimeException ignored) {
            // reconciliation is best-effort and must never stop the scheduler
        }
    }

    public void close() {
        refresher.shutdownNow();
    }

    /** Activates every enabled stored definition. Safe to call on each pod at startup. */
    public int loadAll() {
        int loaded = 0;
        for (StoredSchedule definition : definitions.list()) {
            if (definition.enabled()) {
                activated.put(definition.schedule().id(), activate(definition));
                loaded++;
            }
        }
        return loaded;
    }

    public int listActiveCount() {
        return activated.size();
    }

    public ScheduleId publish(StoredSchedule definition) {
        definitions.save(definition);
        ScheduleId id = definition.schedule().id();
        if (definition.enabled()) {
            activated.put(id, activate(definition));
        }
        return id;
    }

    public void unpublish(ScheduleId id) {
        definitions.remove(id);
        ScheduleId effective = activated.remove(id);
        if (effective != null) {
            horae.handle(effective).cancel();
        }
    }

    public void pause(ScheduleId id) {
        horae.handle(effective(id)).pause();
    }

    public void resume(ScheduleId id) {
        horae.handle(effective(id)).resume();
    }

    private ScheduleId effective(ScheduleId id) {
        ScheduleId effective = activated.get(id);
        if (effective == null) {
            // Ops-only pods may manage a schedule they do not execute locally.
            definitions.find(id).orElseThrow(() -> HoraeException.notFound("unknown schedule: " + id));
            return id;
        }
        return effective;
    }

    private ScheduleId activate(StoredSchedule definition) {
        Job job = handlers.find(definition.job().handler())
                .orElseThrow(() -> HoraeException.notFound(
                        "unknown job handler: " + definition.job().handler()));
        return horae.schedule(definition.job().toDefinition(job),
                toSchedule(definition.schedule()), definition.schedule().misfire());
    }

    private static Schedule toSchedule(ScheduleSpec spec) {
        return switch (spec.type()) {
            case "cron" -> Cron.named(spec.id(), spec.expression()).zone(ZoneId.of(spec.zone()));
            case "fixedRate" -> new io.github.thanostsiamis.horae.api.FixedRate(
                    spec.id(), spec.initialDelay(), spec.period());
            case "once" -> new io.github.thanostsiamis.horae.api.Once(spec.id(), spec.fireAt());
            default -> throw HoraeException.invalidArgument("unsupported schedule type: " + spec.type());
        };
    }
}
