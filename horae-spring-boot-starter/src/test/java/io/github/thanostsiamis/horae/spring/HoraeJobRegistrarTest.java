package io.github.thanostsiamis.horae.spring;

import io.github.thanostsiamis.horae.api.HoraeException;
import io.github.thanostsiamis.horae.api.JobExecutionContext;
import io.github.thanostsiamis.horae.api.PageRequest;
import io.github.thanostsiamis.horae.core.DefaultHorae;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Annotation-to-schedule translation, which the auto-configuration test only touches indirectly. */
class HoraeJobRegistrarTest {

    static class GoodJobs {
        @HoraeJob(id = "cron-job", cron = "0 0 3 * * ?", zone = "Europe/Athens")
        void nightly() {
        }

        @HoraeJob(id = "context-job", fixedRate = "PT1S")
        void withContext(JobExecutionContext context) {
        }
    }

    static class BadSignature {
        @HoraeJob(id = "bad-signature", fixedRate = "PT1S")
        void wrongArgument(String value) {
        }
    }

    static class MissingSchedule {
        @HoraeJob(id = "no-schedule")
        void unscheduled() {
        }
    }

    @Test
    void registersCronAndContextMethods() {
        DefaultHorae horae = DefaultHorae.builder().build();
        try {
            new HoraeJobRegistrar(horae).postProcessAfterInitialization(new GoodJobs(), "goodJobs");

            assertThat(horae.list(PageRequest.DEFAULT).items())
                    .extracting(snapshot -> snapshot.id().value())
                    .contains("cron-job", "context-job")
                    .hasSize(2);
        } finally {
            horae.close();
        }
    }

    @Test
    void rejectsUnsupportedMethodSignaturesAndMissingSchedules() {
        DefaultHorae horae = DefaultHorae.builder().build();
        HoraeJobRegistrar registrar = new HoraeJobRegistrar(horae);
        try {
            assertThatThrownBy(() -> registrar.postProcessAfterInitialization(new BadSignature(), "bad"))
                    .isInstanceOf(HoraeException.class)
                    .hasMessageContaining("zero arguments");
            assertThatThrownBy(() -> registrar.postProcessAfterInitialization(new MissingSchedule(), "missing"))
                    .isInstanceOf(HoraeException.class)
                    .hasMessageContaining("needs cron or fixedRate");
        } finally {
            horae.close();
        }
    }
}
