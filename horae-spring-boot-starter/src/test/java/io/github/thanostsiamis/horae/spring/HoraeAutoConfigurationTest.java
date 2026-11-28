package io.github.thanostsiamis.horae.spring;

import io.github.thanostsiamis.horae.api.SchedulerState;
import io.github.thanostsiamis.horae.core.DefaultHorae;
import io.github.thanostsiamis.horae.core.InMemoryJobStore;
import io.github.thanostsiamis.horae.jdbc.JdbcJobStore;
import org.h2.jdbcx.JdbcDataSource;
import org.junit.jupiter.api.Test;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import javax.sql.DataSource;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

class HoraeAutoConfigurationTest {

    private final ApplicationContextRunner runner = new ApplicationContextRunner()
            .withConfiguration(AutoConfigurations.of(HoraeAutoConfiguration.class));

    @Test
    void registersAnnotatedJobsWithInMemoryStore() throws Exception {
        runner.withUserConfiguration(Jobs.class)
                .run(context -> {
                    assertThat(context).hasSingleBean(DefaultHorae.class);
                    assertThat(context.getBean(io.github.thanostsiamis.horae.api.spi.JobStore.class))
                            .isInstanceOf(InMemoryJobStore.class);
                    assertThat(context).hasSingleBean(io.github.thanostsiamis.horae.api.cal.CalendarStore.class);
                    assertThat(context).hasSingleBean(io.github.thanostsiamis.horae.api.spi.QuotaStore.class);
                    assertThat(context).hasSingleBean(io.github.thanostsiamis.horae.core.ExecutionGate.class);
                    assertThat(context).hasSingleBean(io.github.thanostsiamis.horae.api.control.DefinitionStore.class);
                    assertThat(context).hasSingleBean(io.github.thanostsiamis.horae.api.control.JobHandlerRegistry.class);
                    assertThat(context).hasSingleBean(io.github.thanostsiamis.horae.api.control.AuditStore.class);
                    assertThat(context).hasSingleBean(io.github.thanostsiamis.horae.api.control.ManagementApi.class);
                    assertThat(context).hasSingleBean(io.github.thanostsiamis.horae.core.DeclarativeScheduler.class);
                    DefaultHorae horae = context.getBean(DefaultHorae.class);
                    assertThat(horae.list(new io.github.thanostsiamis.horae.api.PageRequest(1000, 0)).items()).extracting("id.value")
                            .contains("sampleService#heartbeat");
                    assertThat(Jobs.latch.await(3, TimeUnit.SECONDS)).isTrue();
                });
    }

    @Test
    void bootsWithDataSourceAndDefaultSchemaCreation() {
        runner.withUserConfiguration(JdbcConfig.class, Jobs.class)
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    assertThat(context.getBean(io.github.thanostsiamis.horae.api.spi.JobStore.class))
                            .isInstanceOf(io.github.thanostsiamis.horae.jdbc.JdbcJobStore.class);
                });
    }

    @Test
    void usesJdbcStoreWhenDataSourceIsPresent() {
        runner.withUserConfiguration(JdbcConfig.class, Jobs.class)
                .withPropertyValues("horae.jdbc.dialect=h2", "horae.jdbc.initialize-schema=true")
                .run(context -> {
                    assertThat(context.getBean(io.github.thanostsiamis.horae.api.spi.JobStore.class))
                            .isInstanceOf(JdbcJobStore.class);
                    assertThat(context.getBean(DefaultHorae.class).state()).isEqualTo(SchedulerState.STARTED);
                });
    }

    @Configuration(proxyBeanMethods = false)
    static class Jobs {
        static final CountDownLatch latch = new CountDownLatch(1);

        @Bean
        SampleService sampleService() {
            return new SampleService();
        }
    }

    static class SampleService {
        @HoraeJob(id = "sampleService#heartbeat", fixedRate = "PT0.05S", cron = "")
        public void heartbeat() {
            Jobs.latch.countDown();
        }
    }

    @Configuration(proxyBeanMethods = false)
    static class JdbcConfig {
        @Bean
        DataSource dataSource() {
            JdbcDataSource source = new JdbcDataSource();
            source.setURL("jdbc:h2:mem:horae-starter;DB_CLOSE_DELAY=-1");
            source.setUser("sa");
            return source;
        }
    }
}
