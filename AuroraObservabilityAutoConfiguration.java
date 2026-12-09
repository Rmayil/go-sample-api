package com.enterprise.aurora.jooq.config;

import com.enterprise.aurora.jooq.listener.AuroraObservabilityExecuteListener;
import io.micrometer.observation.ObservationRegistry;
import org.jooq.ExecuteListenerProvider;
import org.jooq.impl.DefaultExecuteListenerProvider;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.boot.jooq.autoconfigure.DefaultConfigurationCustomizer;
import org.springframework.context.annotation.Bean;

@AutoConfiguration(after = AuroraJooqAutoConfiguration.class)
@EnableConfigurationProperties(AuroraDbProperties.class)
@ConditionalOnClass(ObservationRegistry.class)
@ConditionalOnProperty(prefix = "enterprise.aurora.writer", name = "jdbc-url")
@ConditionalOnProperty(
    prefix = "enterprise.aurora.observability",
    name = "enabled",
    havingValue = "true",
    matchIfMissing = true
)
public class AuroraObservabilityAutoConfiguration {

    @Bean
    public DefaultConfigurationCustomizer auroraObservabilityJooqCustomizer(
        ObjectProvider<ObservationRegistry> registryProvider,
        AuroraDbProperties props
    ) {
        return configuration -> {
            ObservationRegistry registry = registryProvider.getIfAvailable();
            if (registry != null && registry != ObservationRegistry.NOOP) {
                var listener = new AuroraObservabilityExecuteListener(
                    registry, props.observability(), props.hasSeparateReader()
                );
                ExecuteListenerProvider[] existing = configuration.executeListenerProviders();
                ExecuteListenerProvider[] updated = new ExecuteListenerProvider[existing.length + 1];
                System.arraycopy(existing, 0, updated, 0, existing.length);
                updated[existing.length] = new DefaultExecuteListenerProvider(listener);
                configuration.set(updated);
            }
        };
    }
}
