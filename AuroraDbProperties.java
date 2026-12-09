package com.enterprise.aurora.jooq.config;

import jakarta.validation.Valid;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;
import org.springframework.validation.annotation.Validated;

import java.time.Duration;
import java.util.Map;

@Validated
@ConfigurationProperties(prefix = "enterprise.aurora")
public record AuroraDbProperties(
    @Valid EndpointConfig writer,
    @Valid EndpointConfig reader,
    @Valid @DefaultValue PoolConfig pool,
    @Valid @DefaultValue GuardrailConfig guardrails,
    @Valid @DefaultValue AuditConfig audit,
    @Valid @DefaultValue SecretsConfig secrets,
    @Valid @DefaultValue ObservabilityConfig observability,
    @Valid @DefaultValue FailoverConfig failover
) {
    public boolean hasSeparateReader() {
        return reader != null && reader.jdbcUrl() != null && !reader.jdbcUrl().isBlank();
    }

    public record EndpointConfig(
        @NotBlank String jdbcUrl,
        String username,
        String password,
        String driverClassName,
        @DefaultValue Map<String, String> driverProperties
    ) {
        public EndpointConfig {
            if (jdbcUrl != null && !jdbcUrl.isBlank()
                && !jdbcUrl.startsWith("jdbc:postgresql:")
                && !jdbcUrl.startsWith("jdbc:aws-wrapper:postgresql:")) {
                throw new IllegalArgumentException(
                    "Only PostgreSQL JDBC URLs ('jdbc:postgresql:' or 'jdbc:aws-wrapper:postgresql:') are supported. Found: " + jdbcUrl
                );
            }
        }
    }

    public record PoolConfig(
        @Min(1) @DefaultValue("20") int maxPoolSize,
        @Min(0) @DefaultValue("5") int minIdle,
        @DefaultValue("3s") Duration connectionTimeout,
        @DefaultValue("10m") Duration maxLifetime,
        @DefaultValue("2m") Duration keepaliveTime,
        @DefaultValue("30s") Duration leakDetectionThreshold,
        Duration socketTimeout,
        Duration statementTimeout,
        @DefaultValue("true") boolean tcpKeepAlive,
        @DefaultValue("false") boolean rewriteBatchedInserts
    ) {
        public PoolConfig {
            if (maxPoolSize < 1) {
                throw new IllegalArgumentException("enterprise.aurora.pool.max-pool-size must be >= 1");
            }
            if (minIdle < 0 || minIdle > maxPoolSize) {
                throw new IllegalArgumentException(
                    "enterprise.aurora.pool.min-idle (" + minIdle + ") must be between 0 and max-pool-size (" + maxPoolSize + ")"
                );
            }
            if (statementTimeout != null && statementTimeout.isNegative()) {
                throw new IllegalArgumentException("enterprise.aurora.pool.statement-timeout must not be negative");
            }
        }
    }

    public record GuardrailConfig(
        @DefaultValue("true") boolean blockBlindUpdatesAndDeletes,
        @DefaultValue("false") boolean optimisticLocking,
        @DefaultValue("false") boolean returnAllOnUpdatableRecord,
        @Min(1) @DefaultValue("1000") int defaultBatchSize
    ) {
        public GuardrailConfig {
            if (defaultBatchSize < 1) {
                throw new IllegalArgumentException("enterprise.aurora.guardrails.default-batch-size must be >= 1");
            }
        }
    }

    public record AuditConfig(
        @DefaultValue("false") boolean enabled,
        @DefaultValue("created_by") String createdByColumn,
        @DefaultValue("updated_by") String updatedByColumn
    ) {}

    public record SecretsConfig(
        @DefaultValue("false") boolean enabled,
        String secretId,
        String region,
        @DefaultValue("15m") Duration refreshInterval,
        @DefaultValue("30s") Duration reactiveCooldown
    ) {
        public SecretsConfig {
            if (enabled) {
                if (secretId == null || secretId.isBlank()) {
                    throw new IllegalArgumentException("enterprise.aurora.secrets.secret-id must be set when secrets.enabled=true");
                }
                if (refreshInterval == null || refreshInterval.isZero() || refreshInterval.isNegative()) {
                    throw new IllegalArgumentException("enterprise.aurora.secrets.refresh-interval must be positive");
                }
            }
        }
    }

    public record ObservabilityConfig(
        @DefaultValue("true") boolean enabled,
        @DefaultValue("500ms") Duration slowQueryThreshold,
        @DefaultValue("false") boolean includeSqlInSpans,
        @DefaultValue("false") boolean logSqlOnSlowQuery
    ) {}

    public record FailoverConfig(
        @DefaultValue("true") boolean enabled,
        @Min(1) @DefaultValue("3") int maxRetryAttempts,
        @DefaultValue("250ms") Duration initialBackoff,
        @DefaultValue("5s") Duration maxBackoff,
        String transactionManagerBeanName
    ) {
        public FailoverConfig {
            if (maxRetryAttempts < 1) {
                throw new IllegalArgumentException("enterprise.aurora.failover.max-retry-attempts must be >= 1");
            }
            if (initialBackoff != null && initialBackoff.isNegative()) {
                throw new IllegalArgumentException("enterprise.aurora.failover.initial-backoff must not be negative");
            }
            if (maxBackoff != null && maxBackoff.isNegative()) {
                throw new IllegalArgumentException("enterprise.aurora.failover.max-backoff must not be negative");
            }
        }
    }
}
