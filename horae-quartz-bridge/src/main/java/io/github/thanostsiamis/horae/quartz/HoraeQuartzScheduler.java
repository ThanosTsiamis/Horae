package io.github.thanostsiamis.horae.quartz;

import io.github.thanostsiamis.horae.api.Handle;
import io.github.thanostsiamis.horae.api.Horae;
import io.github.thanostsiamis.horae.api.JobData;
import io.github.thanostsiamis.horae.api.JobDefinition;
import io.github.thanostsiamis.horae.api.MisfirePolicy;
import io.github.thanostsiamis.horae.api.Once;
import io.github.thanostsiamis.horae.api.Schedule;
import io.github.thanostsiamis.horae.api.ScheduleId;
import io.github.thanostsiamis.horae.core.QuartzBridge;
import org.quartz.CronTrigger;
import org.quartz.JobDataMap;
import org.quartz.JobDetail;
import org.quartz.JobKey;
import org.quartz.Scheduler;
import org.quartz.SchedulerException;
import org.quartz.SimpleTrigger;
import org.quartz.Trigger;
import org.quartz.TriggerKey;
import org.quartz.impl.matchers.GroupMatcher;

import java.lang.reflect.InvocationHandler;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.util.Date;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/**
 * A thin {@link Scheduler} facade over Horae for the 80% of Quartz that applications use.
 * Unsupported operations throw {@link UnsupportedOperationException} rather than failing
 * silently, so a migration tells you exactly what needs rewriting.
 */
public final class HoraeQuartzScheduler implements InvocationHandler {

    private record Registration(JobDetail detail, Trigger trigger, ScheduleId scheduleId) {
    }

    private final Horae horae;
    private final Map<JobKey, Registration> registrations = new ConcurrentHashMap<>();
    private final Map<TriggerKey, JobKey> byTrigger = new ConcurrentHashMap<>();
    private volatile boolean started;
    private volatile boolean standby;
    private volatile boolean shutdown;

    private HoraeQuartzScheduler(Horae horae) {
        this.horae = horae;
    }

    /** Wraps a Horae instance in a Quartz-shaped Scheduler. */
    public static Scheduler wrap(Horae horae) {
        if (horae == null) {
            throw new IllegalArgumentException("horae is required");
        }
        HoraeQuartzScheduler handler = new HoraeQuartzScheduler(horae);
        return (Scheduler) Proxy.newProxyInstance(Scheduler.class.getClassLoader(),
                new Class<?>[]{Scheduler.class}, handler);
    }

    @Override
    public Object invoke(Object proxy, Method method, Object[] args) throws Throwable {
        if (method.getDeclaringClass() == Object.class) {
            return handleObject(proxy, method, args);
        }
        try {
            return dispatch(method.getName(), args == null ? new Object[0] : args);
        } catch (InvocationTargetException e) {
            throw e.getCause();
        }
    }

    private Object dispatch(String name, Object[] args) throws Exception {
        return switch (name) {
            case "getSchedulerName" -> "HoraeQuartzBridge";
            case "getSchedulerInstanceId" -> horae.toString();
            case "start", "startDelayed" -> {
                started = true;
                standby = false;
                horae.resume();
                yield null;
            }
            case "startInStandbyMode" -> {
                started = true;
                standby = true;
                yield null;
            }
            case "isStarted" -> started;
            case "standby" -> {
                standby = true;
                horae.pause();
                yield null;
            }
            case "isInStandbyMode" -> standby;
            case "isShutdown", "isClosed" -> shutdown;
            case "shutdown", "shutdownNow" -> {
                shutdown = true;
                started = false;
                horae.close();
                yield null;
            }
            case "clear" -> {
                for (JobKey key : java.util.List.copyOf(registrations.keySet())) {
                    delete(new Object[]{key});
                }
                yield null;
            }
            case "scheduleJob" -> schedule(args);
            case "triggerJob" -> trigger(args);
            case "pauseJob" -> control(args, true);
            case "resumeJob" -> control(args, false);
            case "deleteJob" -> delete(args);
            case "unscheduleJob" -> unschedule(args);
            case "checkExists" -> exists(args);
            case "getJobDetail" -> jobDetail(args);
            case "getTrigger" -> triggerOf(args);
            case "getJobKeys" -> jobKeys(args);
            case "getTriggerKeys" -> triggerKeys(args);
            case "getTriggersOfJob" -> triggersOf(args);
            case "getTriggerState" -> triggerState(args);
            default -> throw unsupported(name);
        };
    }

    private Object schedule(Object[] args) throws Exception {
        JobDetail detail;
        Trigger trigger;
        if (args.length >= 2 && args[0] instanceof JobDetail jobDetail && args[1] instanceof Trigger trig) {
            detail = jobDetail;
            trigger = trig;
        } else if (args.length == 1 && args[0] instanceof Trigger trig) {
            JobKey key = trig.getJobKey();
            detail = registrations.get(key) == null ? null : registrations.get(key).detail();
            if (detail == null) {
                throw new SchedulerException("unknown job: " + key);
            }
            trigger = trig;
        } else {
            throw unsupported("scheduleJob(" + args.length + " args)");
        }
        JobKey key = detail.getKey();
        ScheduleId scheduleId = scheduleId(key);
        HoraeJobFactory factory = new HoraeJobFactory(detail);
        JobDefinition definition = JobDefinition.named(key.getGroup(), key.getName())
                .running(factory::execute)
                .withData(toJobData(detail.getJobDataMap()))
                .build();
        MisfirePolicy policy = misfireOf(trigger);
        horae.schedule(definition, toSchedule(scheduleId, trigger), policy);
        registrations.put(key, new Registration(detail, trigger, scheduleId));
        byTrigger.put(trigger.getKey(), key);
        Handle handle = horae.handle(scheduleId);
        return Date.from(handle.info().nextFireAt());
    }

    private Object trigger(Object[] args) {
        JobKey key = (JobKey) args[0];
        Registration found = require(key);
        horae.handle(found.scheduleId()).triggerNow();
        return null;
    }

    private Object control(Object[] args, boolean pause) {
        JobKey key = (JobKey) args[0];
        Registration found = require(key);
        if (pause) {
            horae.handle(found.scheduleId()).pause();
        } else {
            horae.handle(found.scheduleId()).resume();
        }
        return null;
    }

    private Object delete(Object[] args) {
        JobKey key = (JobKey) args[0];
        Registration removed = registrations.remove(key);
        if (removed != null) {
            horae.handle(removed.scheduleId()).cancel();
            byTrigger.remove(removed.trigger().getKey());
        }
        return removed != null;
    }

    private Object unschedule(Object[] args) {
        TriggerKey triggerKey = (TriggerKey) args[0];
        JobKey key = byTrigger.remove(triggerKey);
        if (key == null) {
            return false;
        }
        Registration found = registrations.get(key);
        if (found != null) {
            horae.handle(found.scheduleId()).cancel();
            registrations.remove(key);
        }
        return true;
    }

    private Object exists(Object[] args) {
        Object key = args[0];
        if (key instanceof JobKey jobKey) {
            return registrations.containsKey(jobKey);
        }
        return byTrigger.containsKey((TriggerKey) key);
    }

    private Object jobDetail(Object[] args) {
        return require((JobKey) args[0]).detail();
    }

    private Object triggerOf(Object[] args) {
        JobKey key = byTrigger.get((TriggerKey) args[0]);
        return key == null ? null : require(key).trigger();
    }

    private Object jobKeys(Object[] args) {
        if (!(args[0] instanceof GroupMatcher<?> matcher)) {
            throw unsupported("getJobKeys");
        }
        Set<JobKey> keys = new HashSet<>();
        @SuppressWarnings("rawtypes")
        GroupMatcher raw = matcher;
        for (JobKey key : registrations.keySet()) {
            if (raw.isMatch(key)) {
                keys.add(key);
            }
        }
        return keys;
    }

    private Object triggerKeys(Object[] args) {
        if (!(args[0] instanceof GroupMatcher<?> matcher)) {
            throw unsupported("getTriggerKeys");
        }
        Set<TriggerKey> keys = new HashSet<>();
        @SuppressWarnings("rawtypes")
        GroupMatcher raw = matcher;
        for (JobKey key : registrations.keySet()) {
            TriggerKey triggerKey = require(key).trigger().getKey();
            if (raw.isMatch(triggerKey)) {
                keys.add(triggerKey);
            }
        }
        return keys;
    }

    private Object triggersOf(Object[] args) {
        return java.util.List.of(require((JobKey) args[0]).trigger());
    }

    private Object triggerState(Object[] args) {
        TriggerKey key = (TriggerKey) args[0];
        JobKey jobKey = byTrigger.get(key);
        if (jobKey == null) {
            return org.quartz.Trigger.TriggerState.NONE;
        }
        var info = horae.handle(require(jobKey).scheduleId()).info();
        return info.paused() ? org.quartz.Trigger.TriggerState.PAUSED
                : org.quartz.Trigger.TriggerState.NORMAL;
    }

    private Registration require(JobKey key) {
        Registration found = registrations.get(key);
        if (found == null) {
            throw new IllegalArgumentException("unknown job: " + key);
        }
        return found;
    }

    private static ScheduleId scheduleId(JobKey key) {
        return ScheduleId.of("quartz/" + key.getGroup() + "/" + key.getName());
    }

    private static Schedule toSchedule(ScheduleId id, Trigger trigger) throws SchedulerException {
        if (!trigger.getStartTime().before(Date.from(Instant.now().plusSeconds(365L * 24 * 3600)))) {
            throw new SchedulerException("trigger start time is implausibly far in the future");
        }
        if (trigger instanceof CronTrigger cron) {
            ZoneId zone = cron.getTimeZone() == null ? ZoneId.systemDefault() : cron.getTimeZone().toZoneId();
            return io.github.thanostsiamis.horae.cron.Cron.named(id, cron.getCronExpression()).zone(zone);
        }
        if (trigger instanceof SimpleTrigger simple && simple.getRepeatCount() == SimpleTrigger.REPEAT_INDEFINITELY) {
            long period = Math.max(1, simple.getRepeatInterval());
            long delay = Math.max(0, simple.getStartTime().getTime() - System.currentTimeMillis());
            return io.github.thanostsiamis.horae.api.FixedRate.after(id,
                    Duration.ofMillis(delay), Duration.ofMillis(period));
        }
        if (trigger instanceof SimpleTrigger simple && simple.getRepeatCount() != 0) {
            // Quartz finite repeat counts cannot be represented by Horae's repeating Schedule
            // contract; fail loudly instead of running forever after a migration.
            throw new UnsupportedOperationException(
                    "HoraeQuartzBridge does not support SimpleTrigger repeatCount=" + simple.getRepeatCount());
        }
        if (trigger instanceof SimpleTrigger simple) {
            return Once.at(id, simple.getStartTime().toInstant());
        }
        throw new SchedulerException("unsupported trigger type: " + trigger.getClass().getName());
    }

    private static MisfirePolicy misfireOf(Trigger trigger) {
        if (trigger instanceof CronTrigger
                && trigger.getMisfireInstruction() == CronTrigger.MISFIRE_INSTRUCTION_DO_NOTHING) {
            return MisfirePolicy.SKIP;
        }
        return MisfirePolicy.FIRE_ONCE_NOW;
    }

    private static JobData toJobData(JobDataMap map) {
        Map<String, String> values = new HashMap<>();
        map.getWrappedMap().forEach((key, value) -> {
            if (value != null) {
                values.put(String.valueOf(key), String.valueOf(value));
            }
        });
        return JobData.of(values);
    }

    private static Object handleObject(Object proxy, Method method, Object[] args) {
        return switch (method.getName()) {
            case "toString" -> "HoraeQuartzScheduler";
            case "hashCode" -> System.identityHashCode(proxy);
            case "equals" -> args != null && args.length == 1 && args[0] == proxy;
            default -> throw unsupported(method.getName());
        };
    }

    private static UnsupportedOperationException unsupported(String name) {
        return new UnsupportedOperationException("HoraeQuartzBridge does not support " + name);
    }

    /** Instantiates and adapts a Quartz Job class into a Horae job body. */
    private static final class HoraeJobFactory {
        private final io.github.thanostsiamis.horae.api.Job task;

        private HoraeJobFactory(JobDetail detail) throws SchedulerException {
            try {
                org.quartz.Job target = detail.getJobClass().getDeclaredConstructor().newInstance();
                this.task = QuartzBridge.wrap(target);
            } catch (ReflectiveOperationException e) {
                throw new SchedulerException("cannot instantiate Quartz job " + detail.getJobClass(), e);
            }
        }

        private void execute(io.github.thanostsiamis.horae.api.JobExecutionContext context) {
            try {
                task.execute(context);
            } catch (Exception e) {
                throw new IllegalStateException("Quartz job failed", e);
            }
        }
    }
}
