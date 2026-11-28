package io.github.thanostsiamis.horae.core;

import io.github.thanostsiamis.horae.api.Job;
import io.github.thanostsiamis.horae.api.control.JobHandlerRegistry;

import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;

public final class InMemoryJobHandlerRegistry implements JobHandlerRegistry {

    private final Map<String, Job> handlers = new ConcurrentHashMap<>();

    @Override
    public Optional<Job> find(String handler) {
        return Optional.ofNullable(handlers.get(handler));
    }

    @Override
    public void register(String handler, Job job) {
        if (handler == null || job == null) {
            throw new IllegalArgumentException("handler and job are required");
        }
        handlers.put(handler, job);
    }
}
