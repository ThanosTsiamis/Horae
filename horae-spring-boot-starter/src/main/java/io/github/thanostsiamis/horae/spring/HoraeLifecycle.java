package io.github.thanostsiamis.horae.spring;

import io.github.thanostsiamis.horae.core.DefaultHorae;
import org.springframework.context.SmartLifecycle;

/**
 * Makes Horae honour Spring Boot's graceful-shutdown phase (and its
 * {@code spring.lifecycle.timeout-per-shutdown-phase} setting) in a pod fleet.
 */
public final class HoraeLifecycle implements SmartLifecycle {

    private final DefaultHorae horae;
    private volatile boolean running;

    public HoraeLifecycle(DefaultHorae horae) {
        this.horae = horae;
    }

    @Override
    public void start() {
        horae.start();
        running = true;
    }

    @Override
    public void stop() {
        horae.close();
        running = false;
    }

    @Override
    public void stop(Runnable callback) {
        try {
            stop();
        } finally {
            callback.run();
        }
    }

    @Override
    public boolean isRunning() {
        return running;
    }

    @Override
    public boolean isAutoStartup() {
        return true;
    }

    @Override
    public int getPhase() {
        return Integer.MAX_VALUE - 100;
    }
}
