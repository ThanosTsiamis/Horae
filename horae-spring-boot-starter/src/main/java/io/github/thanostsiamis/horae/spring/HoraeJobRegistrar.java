package io.github.thanostsiamis.horae.spring;

import io.github.thanostsiamis.horae.api.FixedRate;
import io.github.thanostsiamis.horae.api.Horae;
import io.github.thanostsiamis.horae.api.HoraeException;
import io.github.thanostsiamis.horae.api.JobDefinition;
import io.github.thanostsiamis.horae.api.JobExecutionContext;
import io.github.thanostsiamis.horae.api.RetryPolicy;
import io.github.thanostsiamis.horae.api.Schedule;
import io.github.thanostsiamis.horae.api.ScheduleId;
import io.github.thanostsiamis.horae.cron.Cron;
import org.springframework.beans.factory.config.BeanPostProcessor;
import org.springframework.core.annotation.AnnotationUtils;
import org.springframework.util.ReflectionUtils;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.time.Duration;
import java.time.ZoneId;

/** Turns {@code @HoraeJob} methods into live schedules when their bean is created. */
final class HoraeJobRegistrar implements BeanPostProcessor {

    private final Horae horae;

    HoraeJobRegistrar(Horae horae) {
        this.horae = horae;
    }

    @Override
    public Object postProcessAfterInitialization(Object bean, String beanName) {
        ReflectionUtils.doWithMethods(bean.getClass(), method -> {
            HoraeJob annotation = AnnotationUtils.findAnnotation(method, HoraeJob.class);
            if (annotation != null) {
                register(bean, method, annotation);
            }
        }, method -> !method.isBridge() && !method.isSynthetic());
        return bean;
    }

    private void register(Object bean, Method method, HoraeJob annotation) {
        ReflectionUtils.makeAccessible(method);
        boolean takesContext = method.getParameterCount() == 1
                && method.getParameterTypes()[0] == JobExecutionContext.class;
        if (method.getParameterCount() > (takesContext ? 1 : 0)) {
            throw HoraeException.invalidArgument("@HoraeJob method must take zero arguments or a JobExecutionContext: "
                    + method);
        }
        io.github.thanostsiamis.horae.api.Job task = takesContext
                ? context -> invoke(method, bean, context)
                : context -> invoke(method, bean);

        String id = annotation.id().isEmpty()
                ? bean.getClass().getSimpleName() + "#" + method.getName()
                : annotation.id();
        JobDefinition.Builder builder = JobDefinition.named(id)
                .running(task)
                .shards(annotation.shards())
                .maxConcurrency(annotation.maxConcurrency());
        if (!annotation.retryDelay().isEmpty() && annotation.maxAttempts() > 1) {
            builder.withRetry(RetryPolicy.fixed(Duration.parse(annotation.retryDelay()), annotation.maxAttempts()));
        }
        if (!annotation.timeout().isEmpty()) {
            builder.timeout(Duration.parse(annotation.timeout()));
        }

        Schedule schedule = scheduleFor(id, annotation);
        if (schedule == null) {
            throw HoraeException.invalidArgument("@HoraeJob " + id + " needs cron or fixedRate");
        }
        horae.schedule(builder.build(), schedule, annotation.misfire());
    }

    private static Schedule scheduleFor(String id, HoraeJob annotation) {
        ScheduleId scheduleId = ScheduleId.of(id);
        if (!annotation.cron().isEmpty()) {
            return Cron.named(scheduleId, annotation.cron()).zone(ZoneId.of(annotation.zone()));
        }
        if (!annotation.fixedRate().isEmpty()) {
            return FixedRate.after(scheduleId, Duration.parse(annotation.initialDelay()),
                    Duration.parse(annotation.fixedRate()));
        }
        return null;
    }

    private static void invoke(Method method, Object bean, Object... args) {
        try {
            method.invoke(bean, args);
        } catch (IllegalAccessException e) {
            throw HoraeException.scheduling("cannot access @HoraeJob method " + method, e);
        } catch (InvocationTargetException e) {
            Throwable cause = e.getCause();
            if (cause instanceof RuntimeException runtime) {
                throw runtime;
            }
            throw HoraeException.scheduling("@HoraeJob method failed: " + method, cause);
        }
    }
}
