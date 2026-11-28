package io.github.thanostsiamis.horae.spring;

import io.github.thanostsiamis.horae.api.Horae;
import org.springframework.boot.actuate.info.Info;
import org.springframework.boot.actuate.info.InfoContributor;

import java.util.Map;

/** Publishes scheduler state on the Actuator {@code /info} endpoint. */
public class HoraeInfoContributor implements InfoContributor {

    private final Horae horae;

    public HoraeInfoContributor(Horae horae) {
        this.horae = horae;
    }

    @Override
    public void contribute(Info.Builder builder) {
        builder.withDetail("horae", Map.of(
                "state", horae.state().name(),
                "schedules", horae.count()));
    }
}
