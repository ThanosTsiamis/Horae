package io.github.thanostsiamis.horae.api.spi;

import io.github.thanostsiamis.horae.api.JobExecutionContext;

/** Ships job output to a central store or broker. */
public interface LogSink extends AutoCloseable {

    void append(JobExecutionContext context, String line);

    @Override
    default void close() {
    }
}
