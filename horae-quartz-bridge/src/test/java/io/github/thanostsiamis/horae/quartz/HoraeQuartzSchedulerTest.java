package io.github.thanostsiamis.horae.quartz;

import io.github.thanostsiamis.horae.api.Horae;
import io.github.thanostsiamis.horae.core.DefaultHorae;
import org.junit.jupiter.api.Test;
import org.quartz.JobBuilder;
import org.quartz.JobDetail;
import org.quartz.JobExecutionContext;
import org.quartz.JobExecutionException;
import org.quartz.JobKey;
import org.quartz.Scheduler;
import org.quartz.SimpleScheduleBuilder;
import org.quartz.Trigger;
import org.quartz.TriggerBuilder;

import java.time.Duration;
import java.util.Date;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** An existing Quartz job definition runs unchanged through the Horae facade. */
class HoraeQuartzSchedulerTest {

    public static final class ProbeJob implements org.quartz.Job {
        static final CountDownLatch LATCH = new CountDownLatch(1);
        static final AtomicInteger RUNS = new AtomicInteger();

        @Override
        public void execute(JobExecutionContext context) throws JobExecutionException {
            RUNS.incrementAndGet();
            LATCH.countDown();
        }
    }

    @Test
    void schedulesAndRunsAQuartzJobDetail() throws Exception {
        Horae horae = DefaultHorae.builder().tickInterval(Duration.ofMillis(10)).build();
        horae.start();
        Scheduler scheduler = HoraeQuartzScheduler.wrap(horae);
        try {
            scheduler.start();
            JobDetail detail = JobBuilder.newJob(ProbeJob.class)
                    .withIdentity("probe", "migration").build();
            Trigger trigger = TriggerBuilder.newTrigger()
                    .forJob(detail).withIdentity("probe-trigger", "migration")
                    .startNow()
                    .withSchedule(SimpleScheduleBuilder.simpleSchedule()
                            .withIntervalInMilliseconds(50).repeatForever())
                    .build();

            Date firstFire = scheduler.scheduleJob(detail, trigger);
            JobKey key = JobKey.jobKey("probe", "migration");

            assertThat(firstFire).isNotNull();
            assertThat(scheduler.checkExists(key)).isTrue();
            assertThat(scheduler.getJobDetail(key).getJobClass()).isEqualTo(ProbeJob.class);
            assertThat(ProbeJob.LATCH.await(5, TimeUnit.SECONDS)).isTrue();
            assertThat(ProbeJob.RUNS.get()).isPositive();

            scheduler.pauseJob(key);
            assertThat(horae.handle(io.github.thanostsiamis.horae.api.ScheduleId.of(
                    "quartz/migration/probe")).info().paused()).isTrue();
        } finally {
            scheduler.shutdown();
            horae.close();
        }
    }

    @Test
    void finiteSimpleTriggersAreRejectedInsteadOfRunningForever() {
        Horae horae = DefaultHorae.builder().build();
        Scheduler scheduler = HoraeQuartzScheduler.wrap(horae);
        try {
            JobDetail detail = JobBuilder.newJob(ProbeJob.class)
                    .withIdentity("finite", "migration").build();
            Trigger trigger = TriggerBuilder.newTrigger().forJob(detail)
                    .withIdentity("finite-trigger", "migration").startNow()
                    .withSchedule(SimpleScheduleBuilder.simpleSchedule()
                            .withIntervalInMilliseconds(50).withRepeatCount(2))
                    .build();
            assertThatThrownBy(() -> scheduler.scheduleJob(detail, trigger))
                    .isInstanceOf(UnsupportedOperationException.class)
                    .hasMessageContaining("repeatCount");
        } finally {
            horae.close();
        }
    }

    @Test
    void lifecycleMethodsReflectRealSchedulerState() throws Exception {
        Horae horae = DefaultHorae.builder().build();
        Scheduler scheduler = HoraeQuartzScheduler.wrap(horae);
        scheduler.start();
        assertThat(scheduler.isStarted()).isTrue();
        scheduler.standby();
        assertThat(scheduler.isInStandbyMode()).isTrue();
        scheduler.shutdown();
        assertThat(scheduler.isShutdown()).isTrue();
    }

    @Test
    void unsupportedQuartzOperationsFailLoudly() {
        Horae horae = DefaultHorae.builder().build();
        Scheduler scheduler = HoraeQuartzScheduler.wrap(horae);
        try {
            assertThatThrownBy(scheduler::getJobGroupNames)
                    .isInstanceOf(UnsupportedOperationException.class)
                    .hasMessageContaining("does not support");
        } finally {
            horae.close();
        }
    }
}
