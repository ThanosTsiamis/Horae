package io.github.thanostsiamis.horae.spring;

import io.github.thanostsiamis.horae.api.HoraeException;
import io.github.thanostsiamis.horae.api.Job;
import io.github.thanostsiamis.horae.api.control.JobHandlerRegistry;
import org.springframework.beans.factory.config.BeanPostProcessor;
import org.springframework.core.annotation.AnnotationUtils;
import org.springframework.util.ReflectionUtils;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;

/** Wires @HoraeHandler bean methods into the handler registry. */
public final class HoraeHandlerRegistrar implements BeanPostProcessor {

    private final JobHandlerRegistry registry;

    public HoraeHandlerRegistrar(JobHandlerRegistry registry) {
        this.registry = registry;
    }

    @Override
    public Object postProcessAfterInitialization(Object bean, String beanName) {
        ReflectionUtils.doWithMethods(bean.getClass(), method -> {
            HoraeHandler annotation = AnnotationUtils.findAnnotation(method, HoraeHandler.class);
            if (annotation != null) {
                ReflectionUtils.makeAccessible(method);
                Job job = context -> {
                    try {
                        method.invoke(bean);
                    } catch (IllegalAccessException e) {
                        throw HoraeException.scheduling("cannot access handler " + method, e);
                    } catch (InvocationTargetException e) {
                        Throwable cause = e.getCause();
                        if (cause instanceof RuntimeException runtime) {
                            throw runtime;
                        }
                        throw HoraeException.scheduling("handler failed: " + method, cause);
                    }
                };
                registry.register(annotation.value(), job);
            }
        }, method -> !method.isBridge() && !method.isSynthetic());
        return bean;
    }
}
