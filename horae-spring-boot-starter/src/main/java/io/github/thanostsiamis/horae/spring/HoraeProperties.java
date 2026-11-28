package io.github.thanostsiamis.horae.spring;

import org.springframework.boot.context.properties.ConfigurationProperties;

import java.time.Duration;

@ConfigurationProperties(prefix = "horae")
public class HoraeProperties {

    private boolean enabled = true;
    private Duration tickInterval = Duration.ofMillis(100);
    private Duration leaseDuration = Duration.ofSeconds(30);
    private Duration misfireThreshold = Duration.ofSeconds(1);
    private Duration shutdownTimeout = Duration.ofSeconds(30);
    private int claimBatchSize = 256;
    private int maxConcurrentExecutions = 10_000;
    private int maxPendingExecutions = 100_000;
    private int defaultTenantQuota = 0;
    private final Jdbc jdbc = new Jdbc();

    public boolean isEnabled() {
        return enabled;
    }

    public void setEnabled(boolean enabled) {
        this.enabled = enabled;
    }

    public Duration getTickInterval() {
        return tickInterval;
    }

    public void setTickInterval(Duration tickInterval) {
        this.tickInterval = tickInterval;
    }

    public Duration getLeaseDuration() {
        return leaseDuration;
    }

    public void setLeaseDuration(Duration leaseDuration) {
        this.leaseDuration = leaseDuration;
    }

    public Duration getMisfireThreshold() {
        return misfireThreshold;
    }

    public void setMisfireThreshold(Duration misfireThreshold) {
        this.misfireThreshold = misfireThreshold;
    }

    public Duration getShutdownTimeout() {
        return shutdownTimeout;
    }

    public void setShutdownTimeout(Duration shutdownTimeout) {
        this.shutdownTimeout = shutdownTimeout;
    }

    public int getMaxPendingExecutions() {
        return maxPendingExecutions;
    }

    public void setMaxPendingExecutions(int maxPendingExecutions) {
        this.maxPendingExecutions = maxPendingExecutions;
    }

    public int getDefaultTenantQuota() {
        return defaultTenantQuota;
    }

    public void setDefaultTenantQuota(int defaultTenantQuota) {
        this.defaultTenantQuota = defaultTenantQuota;
    }

    public int getClaimBatchSize() {
        return claimBatchSize;
    }

    public void setClaimBatchSize(int claimBatchSize) {
        this.claimBatchSize = claimBatchSize;
    }

    public int getMaxConcurrentExecutions() {
        return maxConcurrentExecutions;
    }

    public void setMaxConcurrentExecutions(int maxConcurrentExecutions) {
        this.maxConcurrentExecutions = maxConcurrentExecutions;
    }

    public Jdbc getJdbc() {
        return jdbc;
    }

    public static class Jdbc {
        private boolean initializeSchema = true;
        private String dialect = "auto";

        public boolean isInitializeSchema() {
            return initializeSchema;
        }

        public void setInitializeSchema(boolean initializeSchema) {
            this.initializeSchema = initializeSchema;
        }

        public String getDialect() {
            return dialect;
        }

        public void setDialect(String dialect) {
            this.dialect = dialect;
        }
    }
}
