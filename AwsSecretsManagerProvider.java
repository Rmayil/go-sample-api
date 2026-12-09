package com.enterprise.aurora.jooq.secrets;

import software.amazon.awssdk.services.secretsmanager.SecretsManagerClient;
import software.amazon.awssdk.services.secretsmanager.model.GetSecretValueRequest;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

public class AwsSecretsManagerProvider implements AuroraSecretProvider {

    private final SecretsManagerClient client;
    private final String secretId;
    private final ObjectMapper objectMapper;

    public AwsSecretsManagerProvider(
        SecretsManagerClient client,
        String secretId,
        ObjectMapper objectMapper
    ) {
        this.client = client;
        this.secretId = secretId;
        this.objectMapper = objectMapper;
    }

    @Override
    public DbCredentials fetchCredentials() {
        var request = GetSecretValueRequest.builder()
            .secretId(secretId)
            .build();

        String secretString = client.getSecretValue(request).secretString();
        JsonNode node = objectMapper.readTree(secretString);

        return new DbCredentials(
            node.get("username").asString(),
            node.get("password").asString()
        );
    }
}
