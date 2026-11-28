package io.github.thanostsiamis.horae.cron;

import io.github.thanostsiamis.horae.api.HoraeException;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.time.ZoneId;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class CronTest {

    @Test
    void firesAtNextMinuteWhenSecondsAreZero() {
        Cron cron = Cron.named("t1", "0 * * * * ?").zone(ZoneId.of("UTC"));
        Instant after = Instant.parse("2026-01-01T10:15:30Z");
        assertThat(cron.nextAfter(after)).contains(Instant.parse("2026-01-01T10:16:00Z"));
    }

    @Test
    void supportsQuartzDayOfWeekNames() {
        Cron cron = Cron.named("t2", "0 0 0 ? * MON").zone("UTC");
        Instant after = Instant.parse("2026-01-05T12:00:00Z"); // Monday
        assertThat(cron.nextAfter(after)).contains(Instant.parse("2026-01-12T00:00:00Z"));
    }

    @Test
    void supportsLastDayOfMonth() {
        Cron cron = Cron.named("t3", "0 0 0 L * ?").zone("UTC");
        assertThat(cron.nextAfter(Instant.parse("2026-02-01T00:00:00Z")))
                .contains(Instant.parse("2026-02-28T00:00:00Z"));
    }

    @Test
    void supportsNthWeekday() {
        Cron cron = Cron.named("t4", "0 0 0 ? * 6#3").zone("UTC"); // third Friday
        assertThat(cron.nextAfter(Instant.parse("2026-01-01T00:00:00Z")))
                .contains(Instant.parse("2026-01-16T00:00:00Z"));
    }

    @Test
    void supportsNamedSpecialsInDayOfWeek() {
        assertThat(Cron.named("named-nth", "0 0 0 ? * MON#5").zone("UTC")
                .nextAfter(Instant.parse("2026-02-01T00:00:00Z")))
                .contains(Instant.parse("2026-03-30T00:00:00Z"));
        assertThat(Cron.named("named-last", "0 0 0 ? * FRIL").zone("UTC")
                .nextAfter(Instant.parse("2026-01-01T00:00:00Z")))
                .contains(Instant.parse("2026-01-30T00:00:00Z"));
        assertThat(Cron.named("numeric-last", "0 0 0 ? * 6L").zone("UTC")
                .nextAfter(Instant.parse("2026-01-01T00:00:00Z")))
                .contains(Instant.parse("2026-01-30T00:00:00Z"));
    }

    @Test
    void respectsZone() {
        Cron cron = Cron.named("t5", "0 0 9 * * ?").zone("Europe/Athens");
        assertThat(cron.nextAfter(Instant.parse("2026-01-01T00:00:00Z")))
                .contains(Instant.parse("2026-01-01T07:00:00Z"));
    }

    @Test
    void expandsMacros() {
        Cron cron = Cron.named("t6", "@daily").zone("UTC");
        assertThat(cron.nextAfter(Instant.parse("2026-06-01T10:00:00Z")))
                .contains(Instant.parse("2026-06-02T00:00:00Z"));
    }

    @Test
    void denseExpressionWithBacklogDoesNotStall() {
        Cron cron = Cron.named("dense", "* * * * * ?").zone("UTC");
        Instant after = Instant.parse("2026-01-01T20:00:00Z");
        long start = System.nanoTime();
        for (int i = 0; i < 10_000; i++) {
            cron.nextAfter(after);
        }
        long millis = (System.nanoTime() - start) / 1_000_000;
        assertThat(millis).as("10000 nextAfter calls must not stall the ticker").isLessThan(2000);
    }

    @Test
    void leapDaySkipsNonLeapYears() {
        Cron cron = Cron.named("leap-day", "0 0 0 29 2 ?").zone("UTC");
        assertThat(cron.nextAfter(Instant.parse("2026-01-01T00:00:00Z")))
                .contains(Instant.parse("2028-02-29T00:00:00Z"));
    }

    @Test
    void leapDayRespectsCenturyRule() {
        Cron cron = Cron.named("leap-century", "0 0 0 29 2 ?").zone("UTC");
        // 2100 is not a leap year in the proleptic Gregorian calendar.
        assertThat(cron.nextAfter(Instant.parse("2096-03-01T00:00:00Z")))
                .contains(Instant.parse("2104-02-29T00:00:00Z"));
    }

    @Test
    void leapDayWithExplicitYear() {
        assertThat(Cron.named("leap-2028", "0 0 0 29 2 ? 2028").zone("UTC")
                .nextAfter(Instant.parse("2028-01-01T00:00:00Z")))
                .contains(Instant.parse("2028-02-29T00:00:00Z"));
        assertThatThrownBy(() -> Cron.named("leap-2026", "0 0 0 29 2 ? 2026")
                .zone("UTC").nextAfter(Instant.parse("2026-01-01T00:00:00Z")))
                .isInstanceOf(HoraeException.class);
    }

    @Test
    void lastDayOfFebruaryUses29InLeapYear() {
        Cron cron = Cron.named("feb-last", "0 0 0 L 2 ?").zone("UTC");
        assertThat(cron.nextAfter(Instant.parse("2028-02-01T00:00:00Z")))
                .contains(Instant.parse("2028-02-29T00:00:00Z"));
    }

    @Test
    void nearestWeekdayClampsToLastRealDayOfFebruary() {
        Cron cron = Cron.named("feb-w", "0 0 0 29W 2 ?").zone("UTC");
        // 2026-02-28 is a Saturday, so the nearest weekday is Friday the 27th.
        assertThat(cron.nextAfter(Instant.parse("2026-02-01T00:00:00Z")))
                .contains(Instant.parse("2026-02-27T00:00:00Z"));
    }

    @Test
    void rejectsUnboundedYearRange() {
        assertThatThrownBy(() -> Cron.expression("0 0 0 1 1 ? 1-99999999"))
                .isInstanceOf(HoraeException.class)
                .hasMessageContaining("year");
    }

    @Test
    void rejectsInvalidFields() {
        assertThatThrownBy(() -> Cron.expression("0 61 * * * ?")).isInstanceOf(HoraeException.class);
        assertThatThrownBy(() -> Cron.expression("0 0 0 * * ? 3000")).isInstanceOf(HoraeException.class);
        assertThatThrownBy(() -> Cron.expression("bogus")).isInstanceOf(HoraeException.class);
    }
}
