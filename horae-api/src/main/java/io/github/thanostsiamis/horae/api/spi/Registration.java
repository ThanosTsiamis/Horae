package io.github.thanostsiamis.horae.api.spi;

import io.github.thanostsiamis.horae.api.JobDefinition;
import io.github.thanostsiamis.horae.api.MisfirePolicy;
import io.github.thanostsiamis.horae.api.Schedule;

import java.time.Instant;

public record Registration(
        JobDefinition job,
        Schedule schedule,
        MisfirePolicy misfirePolicy,
        Instant firstFireAt) {
}
