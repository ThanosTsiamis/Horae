package io.github.thanostsiamis.horae.benchmarks;

import io.github.thanostsiamis.horae.core.DefaultHoraeBuilder;
import io.github.thanostsiamis.horae.api.JobDefinition;
import io.github.thanostsiamis.horae.api.MisfirePolicy;
import io.github.thanostsiamis.horae.api.Once;
import io.github.thanostsiamis.horae.api.ScheduleId;
import io.github.thanostsiamis.horae.core.DefaultHorae;
import io.github.thanostsiamis.horae.jdbc.JdbcDialect;
import io.github.thanostsiamis.horae.jdbc.JdbcJobStore;
import org.h2.jdbcx.JdbcDataSource;

import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.Statement;
import java.time.Duration;
import java.time.Instant;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

/**
 * Local throughput harness. Defaults to H2 in memory; set HORAE_BENCH_URL / USER /
 * PASSWORD / DIALECT to point it at a real database. The README quotes the H2 result
 * only — no production numbers are invented here.
 */
public final class ThroughputBenchmark {

    private ThroughputBenchmark() {
    }

    public static void main(String[] args) throws Exception {
        int jobs = Integer.parseInt(env("HORAE_BENCH_JOBS", "2000"));
        DataSource dataSource = dataSource();
        JdbcDialect dialect = JdbcDialect.of(env("HORAE_BENCH_DIALECT", "h2"));
        JdbcJobStore store = new JdbcJobStore(dataSource, dialect);
        if (Boolean.parseBoolean(env("HORAE_BENCH_INIT_SCHEMA", "true"))) {
            store.initializeSchema();
        }

        CountDownLatch done = new CountDownLatch(jobs);
        JobDefinition definition = JobDefinition.named("benchmark")
                .running(context -> done.countDown())
                .build();
        DefaultHoraeBuilder builder = DefaultHorae.builder()
                .store(store)
                .tickInterval(Duration.ofMillis(10))
                .leaseDuration(Duration.ofSeconds(30))
                .claimBatchSize(512)
                .maxConcurrentExecutions(1000);
        DefaultHorae horae = builder.build();
        Instant start = Instant.now();
        horae.start();
        try {
            Instant fireAt = Instant.now().minusSeconds(1);
            for (int i = 0; i < jobs; i++) {
                horae.schedule(definition, Once.at(ScheduleId.of("bench-" + i), fireAt),
                        MisfirePolicy.FIRE_ONCE_NOW);
            }
            boolean completed = done.await(120, TimeUnit.SECONDS);
            Duration elapsed = Duration.between(start, Instant.now());
            double perSecond = elapsed.toMillis() == 0 ? 0 : jobs * 1000.0 / elapsed.toMillis();
            System.out.printf("HORAE_BENCH store=%s jobs=%d completed=%s elapsed_ms=%d jobs_per_sec=%.0f%n",
                    dialect.name(), jobs, completed, elapsed.toMillis(), perSecond);
            if (!completed) {
                System.exit(1);
            }
        } finally {
            horae.close();
        }
    }

    private static String env(String name, String fallback) {
        String value = System.getenv(name);
        return value == null || value.isEmpty() ? fallback : value;
    }

    private static DataSource dataSource() throws Exception {
        String url = System.getenv("HORAE_BENCH_URL");
        if (url != null && !url.isEmpty()) {
            String user = env("HORAE_BENCH_USER", "");
            String password = env("HORAE_BENCH_PASSWORD", "");
            return new DataSource() {
                @Override
                public Connection getConnection() throws java.sql.SQLException {
                    return java.sql.DriverManager.getConnection(url, user, password);
                }

                @Override
                public Connection getConnection(String username, String pass) throws java.sql.SQLException {
                    return java.sql.DriverManager.getConnection(url, username, pass);
                }

                @Override
                public java.io.PrintWriter getLogWriter() {
                    return null;
                }

                @Override
                public void setLogWriter(java.io.PrintWriter out) {
                }

                @Override
                public void setLoginTimeout(int seconds) {
                }

                @Override
                public int getLoginTimeout() {
                    return 0;
                }

                @Override
                public <T> T unwrap(Class<T> iface) throws java.sql.SQLException {
                    throw new java.sql.SQLException("not a wrapper");
                }

                @Override
                public boolean isWrapperFor(Class<?> iface) {
                    return false;
                }

                @Override
                public java.util.logging.Logger getParentLogger() {
                    return java.util.logging.Logger.getGlobal();
                }
            };
        }
        JdbcDataSource source = new JdbcDataSource();
        source.setURL("jdbc:h2:mem:horae-bench-" + UUID.randomUUID() + ";DB_CLOSE_DELAY=-1");
        source.setUser("sa");
        try (Connection connection = source.getConnection(); Statement statement = connection.createStatement()) {
            statement.execute("SELECT 1");
        }
        return source;
    }
}
