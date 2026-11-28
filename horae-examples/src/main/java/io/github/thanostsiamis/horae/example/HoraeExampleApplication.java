package io.github.thanostsiamis.horae.example;

import io.github.thanostsiamis.horae.api.JobExecutionContext;
import io.github.thanostsiamis.horae.spring.HoraeJob;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.stereotype.Component;

import java.time.Duration;

@SpringBootApplication
public class HoraeExampleApplication {

    public static void main(String[] args) throws InterruptedException {
        SpringApplication.run(HoraeExampleApplication.class, args);
        // Keep the JVM alive so the embedded dashboard stays reachable; Ctrl+C to stop.
        new java.util.concurrent.CountDownLatch(1).await();
    }

    @Component
    static class ExampleJobs {

        @HoraeJob(
                id = "example-heartbeat",
                fixedRate = "PT5S",
                maxAttempts = 3,
                retryDelay = "PT1S",
                timeout = "PT10S")
        public void heartbeat(JobExecutionContext context) {
            System.out.printf("[%s] heartbeat shard %d/%d, attempt %d%n",
                    context.scheduledAt(), context.shardIndex(), context.shardTotal(), context.attempt());
        }

        @HoraeJob(id = "example-nightly", cron = "0 0 3 * * ?", zone = "Europe/Athens",
                misfire = io.github.thanostsiamis.horae.api.MisfirePolicy.SKIP)
        public void nightly() {
            System.out.println("nightly maintenance at " + Duration.ofSeconds(1));
        }
    }
}
