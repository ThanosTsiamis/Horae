package io.github.thanostsiamis.horae.core;

import io.github.thanostsiamis.horae.api.HoraeException;
import io.github.thanostsiamis.horae.api.Job;
import io.github.thanostsiamis.horae.api.JobExecutionContext;

import java.lang.reflect.Constructor;
import java.lang.reflect.InvocationHandler;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Modifier;
import java.lang.reflect.Proxy;
import java.time.Instant;
import java.util.Date;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.function.Function;

/**
 * Adapts a Quartz-style job to a Horae {@link Job} without a compile-time
 * dependency on Quartz. The wrapped class only needs a public
 * {@code execute(JobExecutionContext)} method — either a real Quartz
 * {@code org.quartz.Job} on the classpath or a POJO with the same shape.
 *
 * <p>The Quartz execution context is created by an adapter function. The
 * default adapter proxies interfaces (including {@code org.quartz.JobExecutionContext}
 * when Quartz is present) and populates beans via conventional setters/fields;
 * callers can pass their own adapter for full control.</p>
 */
public final class QuartzBridge implements Job {

    private static final String QUARTZ_CONTEXT_TYPE = "org.quartz.JobExecutionContext";
    private static final String CONTEXT_SIMPLE_NAME = "JobExecutionContext";

    private final Object target;
    private final Method executeMethod;
    private final Function<JobExecutionContext, Object> contextAdapter;

    private QuartzBridge(Object target, Method executeMethod,
                         Function<JobExecutionContext, Object> contextAdapter) {
        this.target = target;
        this.executeMethod = executeMethod;
        this.contextAdapter = contextAdapter;
    }

    public static QuartzBridge wrap(Object target) {
        Objects.requireNonNull(target, "target");
        return wrap(target, defaultAdapter(contextTypeOf(findExecuteMethod(target.getClass()))));
    }

    public static QuartzBridge wrap(Object target, Function<JobExecutionContext, Object> contextAdapter) {
        Objects.requireNonNull(target, "target");
        Objects.requireNonNull(contextAdapter, "contextAdapter");
        return new QuartzBridge(target, findExecuteMethod(target.getClass()), contextAdapter);
    }

    /** Load and instantiate the job class by name using the context class loader. */
    public static QuartzBridge wrap(String className) throws ClassNotFoundException {
        Objects.requireNonNull(className, "className");
        ClassLoader loader = Thread.currentThread().getContextClassLoader();
        if (loader == null) {
            loader = QuartzBridge.class.getClassLoader();
        }
        return wrap(Class.forName(className, true, loader));
    }

    /** Instantiate via a no-argument constructor and wrap. */
    public static QuartzBridge wrap(Class<?> jobClass) {
        Objects.requireNonNull(jobClass, "jobClass");
        try {
            Constructor<?> constructor = jobClass.getDeclaredConstructor();
            constructor.setAccessible(true);
            return wrap(constructor.newInstance());
        } catch (ReflectiveOperationException e) {
            throw new HoraeException("QUARTZ_BRIDGE_FAILED",
                    "Cannot instantiate Quartz job " + jobClass.getName() + " (no accessible no-arg constructor)", e);
        }
    }

    @Override
    public void execute(JobExecutionContext context) throws Exception {
        Objects.requireNonNull(context, "context");
        Object quartzContext = contextAdapter.apply(context);
        try {
            executeMethod.invoke(target, quartzContext);
        } catch (InvocationTargetException e) {
            Throwable cause = e.getCause();
            if (cause instanceof Exception exception) {
                throw exception;
            }
            if (cause instanceof Error error) {
                throw error;
            }
            throw new HoraeException("QUARTZ_BRIDGE_FAILED", "Quartz job failed: " + cause, cause);
        }
    }

    public Object target() {
        return target;
    }

    public Method executeMethod() {
        return executeMethod;
    }

    private static Method findExecuteMethod(Class<?> type) {
        Method fallback = null;
        for (Method method : type.getMethods()) {
            if (!method.getName().equals("execute") || method.getParameterCount() != 1
                    || Modifier.isStatic(method.getModifiers())) {
                continue;
            }
            Class<?> parameter = method.getParameterTypes()[0];
            if (QUARTZ_CONTEXT_TYPE.equals(parameter.getName())) {
                return accessible(method);
            }
            if (CONTEXT_SIMPLE_NAME.equals(parameter.getSimpleName())) {
                fallback = accessible(method);
            }
        }
        if (fallback == null) {
            throw HoraeException.invalidArgument("No execute(JobExecutionContext) method on " + type.getName());
        }
        return fallback;
    }

    private static Method accessible(Method method) {
        method.setAccessible(true);
        return method;
    }

    private static Class<?> contextTypeOf(Method method) {
        return method.getParameterTypes()[0];
    }

    /** Build the default context adapter for the discovered parameter type. */
    public static Function<JobExecutionContext, Object> defaultAdapter(Class<?> contextType) {
        Objects.requireNonNull(contextType, "contextType");
        if (contextType.isInterface()) {
            return context -> Proxy.newProxyInstance(contextType.getClassLoader(),
                    new Class<?>[]{contextType}, proxyHandler(contextType, context));
        }
        return context -> populate(createBean(contextType), context);
    }

    private static InvocationHandler proxyHandler(Class<?> type, JobExecutionContext context) {
        return (proxy, method, args) -> {
            String name = method.getName();
            if (method.getParameterCount() == 1 && "equals".equals(name)) {
                return proxy == args[0];
            }
            if (method.getParameterCount() == 0) {
                switch (name) {
                    case "toString":
                        return "QuartzBridgeContext[" + context.executionId() + "]";
                    case "hashCode":
                        return System.identityHashCode(proxy);
                    default:
                        Object value = valueFor(name, method.getReturnType(), context, type);
                        if (value != null) {
                            return value;
                        }
                }
            }
            return defaultValue(method.getReturnType());
        };
    }

    private static Object valueFor(String name, Class<?> returnType,
                                   JobExecutionContext context, Class<?> proxyType) {
        switch (name) {
            case "getMergedJobDataMap":
            case "getJobDataMap":
                if (Map.class.isAssignableFrom(returnType)) {
                    return compatible(returnType, new LinkedHashMap<>(context.data().values()));
                }
                return null;
            case "getFireTime":
                return compatible(returnType, Date.from(context.scheduledAt()));
            case "getScheduledFireTime":
                return compatible(returnType, Date.from(context.startedAt()));
            case "getFireTimeAfter":
                return null;
            case "getJobDetail":
            case "getTrigger":
            case "getKey":
                if (returnType.isInterface() && returnType != proxyType) {
                    return Proxy.newProxyInstance(returnType.getClassLoader(), new Class<?>[]{returnType},
                            proxyHandler(returnType, context));
                }
                return null;
            case "getName":
                return compatible(returnType, context.jobId().name());
            case "getGroup":
                return compatible(returnType, context.jobId().group());
            case "getFireInstanceId":
                return compatible(returnType, context.executionId().toString());
            case "getRefireCount":
                return compatible(returnType, Math.max(0, context.attempt() - 1));
            case "isRecovering":
            case "isVolatile":
            case "isDurable":
            case "isConcurrentExecutionDisallowed":
            case "requestsRecovery":
                return compatible(returnType, false);
            default:
                return null;
        }
    }

    private static Object createBean(Class<?> contextType) {
        try {
            Constructor<?> constructor = contextType.getDeclaredConstructor();
            constructor.setAccessible(true);
            return constructor.newInstance();
        } catch (ReflectiveOperationException e) {
            throw new HoraeException("INVALID_ARGUMENT", "Cannot build " + contextType.getName()
                    + " for the Quartz context; pass an explicit context adapter", e);
        }
    }

    private static Object populate(Object bean, JobExecutionContext context) {
        Map<String, Object> values = new LinkedHashMap<>();
        values.put("idempotencyKey", context.idempotencyKey());
        values.put("jobName", context.jobId().name());
        values.put("name", context.jobId().name());
        values.put("group", context.jobId().group());
        values.put("tenant", context.jobId().tenant());
        values.put("scheduleId", context.scheduleId().value());
        values.put("executionId", context.executionId().toString());
        values.put("fireInstanceId", context.executionId().toString());
        values.put("attempt", context.attempt());
        values.put("refireCount", Math.max(0, context.attempt() - 1));
        values.put("scheduledAt", context.scheduledAt());
        values.put("startedAt", context.startedAt());
        values.put("fireTime", context.scheduledAt());
        values.put("data", new LinkedHashMap<>(context.data().values()));

        Class<?> type = bean.getClass();
        values.forEach((key, value) -> setProperty(bean, type, key, value));
        return bean;
    }

    private static void setProperty(Object bean, Class<?> type, String name, Object value) {
        String suffix = Character.toUpperCase(name.charAt(0)) + name.substring(1);
        try {
            Method setter = type.getMethod("set" + suffix, value.getClass());
            setter.invoke(bean, value);
            return;
        } catch (NoSuchMethodException ignored) {
            // fall through to fields / other setter shapes
        } catch (ReflectiveOperationException e) {
            throw new HoraeException("QUARTZ_BRIDGE_FAILED", "Cannot set " + name + " on " + type.getName(), e);
        }
        try {
            java.lang.reflect.Field field = type.getDeclaredField(name);
            field.setAccessible(true);
            if (field.getType().isInstance(value)) {
                field.set(bean, value);
            }
        } catch (ReflectiveOperationException ignored) {
            // absent property: simply skip
        }
    }

    private static Object compatible(Class<?> type, Object value) {
        if (value == null) {
            return null;
        }
        if (type == Object.class || type.isInstance(value)) {
            return value;
        }
        if (type == String.class) {
            return String.valueOf(value);
        }
        if (value instanceof Number number) {
            if (type == int.class || type == Integer.class) {
                return number.intValue();
            }
            if (type == long.class || type == Long.class) {
                return number.longValue();
            }
            if (type == short.class || type == Short.class) {
                return number.shortValue();
            }
            if (type == byte.class || type == Byte.class) {
                return number.byteValue();
            }
            if (type == double.class || type == Double.class) {
                return number.doubleValue();
            }
            if (type == float.class || type == Float.class) {
                return number.floatValue();
            }
        }
        if (value instanceof Boolean booleanValue && (type == boolean.class || type == Boolean.class)) {
            return booleanValue;
        }
        if (value instanceof Instant instant && type == Date.class) {
            return Date.from(instant);
        }
        return null;
    }

    private static Object defaultValue(Class<?> type) {
        if (!type.isPrimitive()) {
            return null;
        }
        if (type == boolean.class) {
            return false;
        }
        if (type == char.class) {
            return '\0';
        }
        if (type == byte.class) {
            return (byte) 0;
        }
        if (type == short.class) {
            return (short) 0;
        }
        if (type == int.class) {
            return 0;
        }
        if (type == long.class) {
            return 0L;
        }
        if (type == float.class) {
            return 0.0f;
        }
        if (type == double.class) {
            return 0.0d;
        }
        return null;
    }
}
