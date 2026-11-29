package io.github.thanostsiamis.horae.spring;

import io.github.thanostsiamis.horae.api.Horae;
import io.github.thanostsiamis.horae.api.JobListener;
import io.github.thanostsiamis.horae.api.spi.JobStore;
import io.github.thanostsiamis.horae.api.failure.FailureStore;
import io.github.thanostsiamis.horae.core.DefaultHorae;
import io.github.thanostsiamis.horae.core.DefaultHoraeBuilder;
import io.github.thanostsiamis.horae.core.DistributedQuotaGate;
import io.github.thanostsiamis.horae.core.ExecutionGate;
import io.github.thanostsiamis.horae.core.InMemoryAuditStore;
import io.github.thanostsiamis.horae.core.InMemoryCalendarStore;
import io.github.thanostsiamis.horae.core.InMemoryDefinitionStore;
import io.github.thanostsiamis.horae.core.InMemoryJobHandlerRegistry;
import io.github.thanostsiamis.horae.core.DeclarativeScheduler;
import io.github.thanostsiamis.horae.core.DefaultManagementApi;
import io.github.thanostsiamis.horae.core.InMemoryQuotaStore;
import io.github.thanostsiamis.horae.core.InMemoryJobStore;
import io.github.thanostsiamis.horae.core.InMemoryFailureStore;
import io.github.thanostsiamis.horae.jdbc.JdbcDialect;
import io.github.thanostsiamis.horae.jdbc.JdbcJobStore;
import io.github.thanostsiamis.horae.jdbc.JdbcFailureStore;
import io.github.thanostsiamis.horae.jdbc.JdbcAuditStore;
import io.github.thanostsiamis.horae.jdbc.JdbcCalendarStore;
import io.github.thanostsiamis.horae.jdbc.JdbcDefinitionStore;
import io.github.thanostsiamis.horae.jdbc.JdbcQuotaStore;
import io.github.thanostsiamis.horae.api.cal.CalendarStore;
import io.github.thanostsiamis.horae.api.control.AuditStore;
import io.github.thanostsiamis.horae.api.control.DefinitionStore;
import io.github.thanostsiamis.horae.api.control.JobHandlerRegistry;
import io.github.thanostsiamis.horae.api.control.ManagementApi;
import io.github.thanostsiamis.horae.api.control.RbacPolicy;
import io.github.thanostsiamis.horae.api.spi.QuotaStore;
import io.github.thanostsiamis.horae.api.spi.TraceContextProvider;
import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;

import javax.sql.DataSource;
import java.sql.Connection;
import java.util.Collection;
import java.util.Locale;
import java.time.Clock;

/** Zero-configuration Horae for Spring Boot applications. */
@AutoConfiguration
@EnableConfigurationProperties(HoraeProperties.class)
@ConditionalOnProperty(prefix = "horae", name = "enabled", havingValue = "true", matchIfMissing = true)
public class HoraeAutoConfiguration {

    @Bean
    @ConditionalOnMissingBean(Clock.class)
    public Clock horaeClock() {
        return Clock.systemUTC();
    }

    @Bean
    @ConditionalOnMissingBean(JobStore.class)
    public JobStore horaeJobStore(ObjectProvider<DataSource> dataSource, HoraeProperties properties) {
        // getIfUnique() is null both with no DataSource and with an ambiguous set of them.
        DataSource source = dataSource.getIfUnique();
        if (source == null && dataSource.stream().count() > 1) {
            throw new IllegalStateException(
                    "multiple DataSource beans and none is @Primary: Horae cannot choose a job store");
        }
        if (source == null) {
            return new InMemoryJobStore();
        }
        JdbcJobStore store = new JdbcJobStore(source, detectDialect(source, properties));
        if (properties.getJdbc().isInitializeSchema()) {
            store.initializeSchema();
        }
        return store;
    }

    private static JdbcDialect detectDialect(DataSource source, HoraeProperties properties) {
        String configured = properties.getJdbc().getDialect();
        if (!"auto".equalsIgnoreCase(configured)) {
            return JdbcDialect.of(configured);
        }
        try (Connection connection = source.getConnection()) {
            String product = connection.getMetaData().getDatabaseProductName().toLowerCase(Locale.ROOT);
            if (product.contains("postgres")) {
                return JdbcDialect.POSTGRESQL;
            }
            if (product.contains("mysql") || product.contains("maria")) {
                return JdbcDialect.MYSQL;
            }
            if (product.contains("h2")) {
                return JdbcDialect.H2;
            }
        } catch (Exception ignored) {
            // Fall through to the safe default.
        }
        return JdbcDialect.POSTGRESQL;
    }

    @Bean
    @ConditionalOnMissingBean(FailureStore.class)
    public FailureStore horaeFailureStore(ObjectProvider<DataSource> dataSource, HoraeProperties properties) {
        DataSource source = dataSource.getIfUnique();
        if (source == null) {
            return new InMemoryFailureStore();
        }
        JdbcFailureStore store = new JdbcFailureStore(source);
        if (properties.getJdbc().isInitializeSchema()) {
            store.initializeSchema();
        }
        return store;
    }

    @Bean
    @ConditionalOnMissingBean(CalendarStore.class)
    public CalendarStore horaeCalendarStore(ObjectProvider<DataSource> dataSource, HoraeProperties properties) {
        DataSource source = dataSource.getIfUnique();
        if (source == null) {
            return new InMemoryCalendarStore();
        }
        JdbcCalendarStore store = new JdbcCalendarStore(source);
        if (properties.getJdbc().isInitializeSchema()) {
            store.initializeSchema();
        }
        return store;
    }

    @Bean
    @ConditionalOnMissingBean(QuotaStore.class)
    public QuotaStore horaeQuotaStore(ObjectProvider<DataSource> dataSource, HoraeProperties properties) {
        DataSource source = dataSource.getIfUnique();
        if (source == null) {
            return new InMemoryQuotaStore();
        }
        JdbcQuotaStore store = new JdbcQuotaStore(source);
        if (properties.getJdbc().isInitializeSchema()) {
            store.initializeSchema();
        }
        return store;
    }

    @Bean
    @ConditionalOnMissingBean(ExecutionGate.class)
    public ExecutionGate horaeExecutionGate(QuotaStore quotaStore, HoraeProperties properties, Clock clock) {
        int quota = properties.getDefaultTenantQuota();
        return quota > 0 ? new DistributedQuotaGate(quotaStore, quota, java.time.Duration.ofMinutes(1), clock)
                : tenant -> true;
    }

    @Bean
    @ConditionalOnMissingBean(DefinitionStore.class)
    public DefinitionStore horaeDefinitionStore(ObjectProvider<DataSource> dataSource, HoraeProperties properties) {
        DataSource source = dataSource.getIfUnique();
        if (source == null) {
            return new InMemoryDefinitionStore();
        }
        JdbcDefinitionStore store = new JdbcDefinitionStore(source);
        if (properties.getJdbc().isInitializeSchema()) {
            store.initializeSchema();
        }
        return store;
    }

    @Bean
    @ConditionalOnMissingBean(JobHandlerRegistry.class)
    public JobHandlerRegistry horaeHandlerRegistry() {
        return new InMemoryJobHandlerRegistry();
    }

    @Bean
    @ConditionalOnMissingBean(AuditStore.class)
    public AuditStore horaeAuditStore(ObjectProvider<DataSource> dataSource, HoraeProperties properties) {
        DataSource source = dataSource.getIfUnique();
        if (source == null) {
            return new InMemoryAuditStore();
        }
        JdbcAuditStore store = new JdbcAuditStore(source);
        if (properties.getJdbc().isInitializeSchema()) {
            store.initializeSchema();
        }
        return store;
    }

    @Bean
    @ConditionalOnMissingBean(RbacPolicy.class)
    public RbacPolicy horaeRbacPolicy() {
        return RbacPolicy.defaultPolicy();
    }

    @Bean(initMethod = "start", destroyMethod = "close")
    public DeclarativeScheduler horaeDeclarativeScheduler(Horae horae, DefinitionStore definitions,
                                                         JobHandlerRegistry handlers) {
        return new DeclarativeScheduler(horae, definitions, handlers);
    }

    @Bean
    public ManagementApi horaeManagementApi(Horae horae, DefinitionStore definitions,
                                            DeclarativeScheduler scheduler,
                                            io.github.thanostsiamis.horae.api.failure.FailureStore failures,
                                            AuditStore audit, RbacPolicy rbac, Clock clock) {
        return new DefaultManagementApi(horae, definitions, scheduler, failures, audit, rbac, clock);
    }

    @Bean
    public HoraeHandlerRegistrar horaeHandlerRegistrar(JobHandlerRegistry registry) {
        return new HoraeHandlerRegistrar(registry);
    }

    @Bean(initMethod = "start", destroyMethod = "close")
    @ConditionalOnMissingBean(DefaultHorae.class)
    public DefaultHorae horae(JobStore store, FailureStore failureStore, CalendarStore calendarStore,
                             ExecutionGate executionGate, Clock clock, HoraeProperties properties,
                             ObjectProvider<MeterRegistry> meterRegistry,
                             ObjectProvider<Collection<JobListener>> listeners,
                             ObjectProvider<TraceContextProvider> traceContextProvider) {
        DefaultHoraeBuilder builder = DefaultHorae.builder()
                .store(store)
                .clock(clock)
                .failureStore(failureStore)
                .calendarStore(calendarStore)
                .executionGate(executionGate)
                .maxPendingExecutions(properties.getMaxPendingExecutions())
                .tickInterval(properties.getTickInterval())
                .leaseDuration(properties.getLeaseDuration())
                .misfireThreshold(properties.getMisfireThreshold())
                .shutdownTimeout(properties.getShutdownTimeout())
                .claimBatchSize(properties.getClaimBatchSize())
                .maxConcurrentExecutions(properties.getMaxConcurrentExecutions());
        MeterRegistry registry = meterRegistry.getIfAvailable();
        if (registry != null) {
            builder.meterRegistry(registry);
        }
        listeners.ifAvailable(builder::listeners);
        traceContextProvider.ifAvailable(builder::traceContextProvider);
        return builder.build();
    }

    @Bean
    public HoraeLifecycle horaeLifecycle(DefaultHorae horae) {
        return new HoraeLifecycle(horae);
    }

    @Bean
    public HoraeJobRegistrar horaeJobRegistrar(DefaultHorae horae) {
        return new HoraeJobRegistrar(horae);
    }

    @AutoConfiguration
    @ConditionalOnClass(name = "org.springframework.boot.actuate.info.InfoContributor")
    static class ActuatorSupport {
        @Bean
        @ConditionalOnMissingBean
        HoraeInfoContributor horaeInfoContributor(Horae horae) {
            return new HoraeInfoContributor(horae);
        }

        @Bean
        @ConditionalOnMissingBean
        HoraeHealthIndicator horaeHealthIndicator(Horae horae) {
            return new HoraeHealthIndicator(horae);
        }
    }
}
