package io.github.thanostsiamis.horae.extensions.log;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.thanostsiamis.horae.api.HoraeException;
import io.github.thanostsiamis.horae.api.JobExecutionContext;
import io.github.thanostsiamis.horae.api.spi.EventPublisher;
import io.github.thanostsiamis.horae.extensions.event.InMemoryEventPublisher;
import io.github.thanostsiamis.horae.extensions.support.TestContexts;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class BatchingLogSinkTest {

    private static final ObjectMapper MAPPER = new ObjectMapper();

    @Test
    void linesAreBatchedAndPublishedAsJsonWithContextHeaders() throws Exception {
        InMemoryEventPublisher publisher = new InMemoryEventPublisher();
        JobExecutionContext context = TestContexts.context("batching");
        BatchingLogSink sink = BatchingLogSink.builder(publisher, "horae.logs")
                .batchSize(2)
                .flushInterval(null)
                .build();

        sink.append(context, "first");
        assertThat(publisher.count()).isZero();
        sink.append(context, "second");

        assertThat(publisher.count()).isEqualTo(1);
        InMemoryEventPublisher.PublishedEvent event = publisher.events().getFirst();
        assertThat(event.topic()).isEqualTo("horae.logs");
        assertThat(event.headers())
                .containsEntry("content-type", "application/json")
                .containsEntry("x-horae-count", "2")
                .containsEntry("x-horae-job-id", "batching");
        JsonNode records = MAPPER.readTree(event.payload());
        assertThat(records).hasSize(2);
        assertThat(records.get(0).get("line").asText()).isEqualTo("first");
        assertThat(records.get(1).get("line").asText()).isEqualTo("second");
        assertThat(records.get(0).get("executionId").asText()).isEqualTo(context.executionId().toString());
        assertThat(records.get(0).get("attempt").asInt()).isEqualTo(1);

        sink.append(context, "third");
        assertThat(publisher.count()).isEqualTo(1);
        sink.flush();
        assertThat(publisher.count()).isEqualTo(2);
        assertThat(MAPPER.readTree(publisher.events().get(1).payload()).get(0).get("line").asText())
                .isEqualTo("third");

        sink.close();
        assertThatThrownBy(() -> sink.append(context, "late"))
                .isInstanceOf(HoraeException.class);
    }

    @Test
    void failedPublishIsRetainedAndRetriedOnNextFlush() {
        InMemoryEventPublisher delegate = new InMemoryEventPublisher();
        FlakyPublisher publisher = new FlakyPublisher(delegate, 1);
        BatchingLogSink sink = BatchingLogSink.builder(publisher, "horae.logs")
                .batchSize(10)
                .flushInterval(null)
                .build();
        JobExecutionContext context = TestContexts.context("retry");

        sink.append(context, "line");
        sink.flush();
        assertThat(publisher.failures).isEqualTo(1);
        assertThat(sink.failedFlushes()).isEqualTo(1);
        assertThat(sink.bufferedLines()).isEqualTo(1);
        assertThat(delegate.count()).isZero();

        sink.flush();
        assertThat(delegate.count()).isEqualTo(1);
        assertThat(sink.bufferedLines()).isZero();
    }

    @Test
    void oldestBatchesAreDroppedWhenTheBufferIsFull() {
        InMemoryEventPublisher delegate = new InMemoryEventPublisher();
        FlakyPublisher publisher = new FlakyPublisher(delegate, 100);
        BatchingLogSink sink = BatchingLogSink.builder(publisher, "horae.logs")
                .batchSize(1)
                .maxBufferedLines(2)
                .flushInterval(null)
                .build();
        JobExecutionContext context = TestContexts.context("overflow");

        for (int i = 0; i < 4; i++) {
            sink.append(context, "line-" + i);
        }
        assertThat(sink.droppedLines()).isEqualTo(2);
        assertThat(sink.bufferedLines()).isEqualTo(2);
        assertThat(delegate.count()).isZero();
    }

    @Test
    void periodicFlushShipsBufferedLinesWithoutAnExplicitCall() throws Exception {
        InMemoryEventPublisher publisher = new InMemoryEventPublisher();
        BatchingLogSink sink = BatchingLogSink.builder(publisher, "horae.logs")
                .batchSize(100)
                .flushInterval(Duration.ofMillis(20))
                .build();
        sink.append(TestContexts.context("timer"), "timer-line");
        for (int i = 0; i < 100 && publisher.count() == 0; i++) {
            Thread.sleep(20);
        }
        assertThat(publisher.count()).isEqualTo(1);
        sink.close();
    }

    private static final class FlakyPublisher implements EventPublisher {
        private final EventPublisher delegate;
        private int failuresLeft;
        private int failures;

        private FlakyPublisher(EventPublisher delegate, int failuresLeft) {
            this.delegate = delegate;
            this.failuresLeft = failuresLeft;
        }

        @Override
        public void publish(String topic, Map<String, String> headers, String payload) {
            if (failuresLeft-- > 0) {
                failures++;
                throw new HoraeException("TEST_FAILURE", "broker unavailable");
            }
            delegate.publish(topic, headers, payload);
        }
    }
}
