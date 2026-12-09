package com.enterprise.aurora.jooq.config;

import com.enterprise.aurora.jooq.secrets.AuroraSecretProvider;
import com.enterprise.aurora.jooq.secrets.AwsSecretsManagerProvider;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.secretsmanager.SecretsManagerClient;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.json.JsonMapper;

@AutoConfiguration(before = AuroraJooqAutoConfiguration.class)
@EnableConfigurationProperties(AuroraDbProperties.class)
@ConditionalOnClass({SecretsManagerClient.class, ObjectMapper.class})
@ConditionalOnProperty(prefix = "enterprise.aurora.secrets", name = "enabled", havingValue = "true")
public class AuroraSecretsAutoConfiguration {

    @Bean
    @ConditionalOnMissingBean
    public SecretsManagerClient secretsManagerClient(AuroraDbProperties props) {
        var builder = SecretsManagerClient.builder();
        if (props.secrets().region() != null && !props.secrets().region().isBlank()) {
            builder.region(Region.of(props.secrets().region()));
        }
        return builder.build();
    }

    @Bean
    @ConditionalOnMissingBean
    public AuroraSecretProvider auroraSecretProvider(
        SecretsManagerClient client,
        AuroraDbProperties props,
        ObjectProvider<ObjectMapper> objectMapperProvider
    ) {
        ObjectMapper mapper = objectMapperProvider.getIfAvailable(() -> JsonMapper.builder().build());
        return new AwsSecretsManagerProvider(client, props.secrets().secretId(), mapper);
    }
}
