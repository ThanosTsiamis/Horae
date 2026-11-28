package io.github.thanostsiamis.horae.extensions.tracing;

import io.github.thanostsiamis.horae.api.TraceContext;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

class OpenTelemetryTraceContextProviderTest {

    @Test
    void invalidSpanYieldsNoTrace() {
        assertThat(new OpenTelemetryTraceContextProvider().current()).isEqualTo(TraceContext.NONE);
    }
}
