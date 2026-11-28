package io.github.thanostsiamis.horae.extensions.tracing;

import io.github.thanostsiamis.horae.api.TraceContext;
import io.github.thanostsiamis.horae.api.spi.TraceContextProvider;
import io.opentelemetry.api.trace.Span;
import io.opentelemetry.api.trace.SpanContext;

/** Captures the active OpenTelemetry span when a schedule is created. */
public final class OpenTelemetryTraceContextProvider implements TraceContextProvider {

    @Override
    public TraceContext current() {
        SpanContext context = Span.current().getSpanContext();
        if (!context.isValid()) {
            return TraceContext.NONE;
        }
        return new TraceContext(context.getTraceId(), context.getSpanId(),
                context.getTraceFlags().asByte());
    }
}
