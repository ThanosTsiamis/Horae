package io.github.thanostsiamis.horae.api.spi;

import io.github.thanostsiamis.horae.api.TraceContext;

/** Captures the current trace when a schedule is registered. */
@FunctionalInterface
public interface TraceContextProvider {

    TraceContext current();

    static TraceContextProvider none() {
        return () -> TraceContext.NONE;
    }
}
