package io.github.thanostsiamis.horae.ops.spring;

import io.github.thanostsiamis.horae.api.Horae;
import io.github.thanostsiamis.horae.api.control.Actor;
import io.github.thanostsiamis.horae.api.control.ManagementApi;
import io.github.thanostsiamis.horae.api.failure.FailureStore;
import io.github.thanostsiamis.horae.ops.DefaultOpsService;
import io.github.thanostsiamis.horae.ops.OpsDashboard;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;

import java.time.Clock;

/** Starts the optional dashboard when horae-ops is on the classpath. */
@AutoConfiguration
@EnableConfigurationProperties(HoraeOpsProperties.class)
@ConditionalOnClass({Horae.class, OpsDashboard.class})
@ConditionalOnProperty(prefix = "horae.ops", name = "enabled", havingValue = "true", matchIfMissing = true)
public class HoraeOpsAutoConfiguration {

    @Bean(initMethod = "start", destroyMethod = "close")
    @ConditionalOnMissingBean
    public OpsDashboard horaeOpsDashboard(Horae horae, FailureStore failures,
                                          HoraeOpsProperties properties,
                                          ObjectProvider<ManagementApi> managementApi,
                                          ObjectProvider<Actor> actor,
                                          ObjectProvider<Clock> clock) {
        return new OpsDashboard(new DefaultOpsService(horae, failures,
                managementApi.getIfAvailable(), actor.getIfAvailable(Actor::system),
                clock.getIfAvailable(Clock::systemUTC)),
                properties.getHost(), properties.getPort(), properties.getToken());
    }
}
