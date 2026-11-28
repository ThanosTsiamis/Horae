package io.github.thanostsiamis.horae.api.control;

import io.github.thanostsiamis.horae.api.Job;

import java.util.Optional;

/** Resolves a handler name to executable work, typically a Spring bean method. */
public interface JobHandlerRegistry extends AutoCloseable {

    Optional<Job> find(String handler);

    void register(String handler, Job job);

    @Override
    default void close() {
    }
}
