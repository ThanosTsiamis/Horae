package io.github.thanostsiamis.horae.spring;

import io.github.thanostsiamis.horae.api.MisfirePolicy;

import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;

/** Registers a Spring bean method as a Horae job. */
@Target(ElementType.METHOD)
@Retention(RetentionPolicy.RUNTIME)
public @interface HoraeJob {

    /** Schedule id; defaults to {@code beanClass#method}. */
    String id() default "";

    /** Quartz-compatible cron expression. Mutually exclusive with {@link #fixedRate()}. */
    String cron() default "";

    /** ISO-8601 duration, e.g. {@code PT30S}. */
    String fixedRate() default "";

    String initialDelay() default "PT0S";

    String zone() default "UTC";

    MisfirePolicy misfire() default MisfirePolicy.FIRE_ONCE_NOW;

    int maxAttempts() default 1;

    String retryDelay() default "PT0S";

    int shards() default 1;

    int maxConcurrency() default 1;

    String timeout() default "";
}
