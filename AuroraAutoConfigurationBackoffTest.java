package com.enterprise.aurora.jooq;

import com.enterprise.aurora.jooq.config.AuroraFailoverAutoConfiguration;
import com.enterprise.aurora.jooq.config.AuroraJooqAutoConfiguration;
import com.enterprise.aurora.jooq.config.AuroraObservabilityAutoConfiguration;
import com.enterprise.aurora.jooq.config.AuroraSecretsAutoConfiguration;
import com.enterprise.aurora.jooq.dml.AuroraDmlExecutor;
import com.enterprise.aurora.jooq.failover.AuroraFailoverRetryTemplate;
import org.junit.jupiter.api.Test;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.jdbc.autoconfigure.DataSourceTransactionManagerAutoConfiguration;
import org.springframework.boot.jooq.autoconfigure.JooqAutoConfiguration;
import org.springframework.boot.test.context.FilteredClassLoader;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.TransactionStatus;
import org.springframework.transaction.support.AbstractPlatformTransactionManager;
import org.springframework.transaction.support.DefaultTransactionStatus;
import org.springframework.transaction.support.SimpleTransactionStatus;
import org.springframework.transaction.support.TransactionSynchronizationManager;
import org.springframework.transaction.support.TransactionTemplate;
import software.amazon.awssdk.services.secretsmanager.SecretsManagerClient;

import javax.sql.DataSource;
import java.sql.SQLException;
import java.time.Duration;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class AuroraAutoConfigurationBackoffTest {

    private final ApplicationContextRunner contextRunner = new ApplicationContextRunner()
        .withConfiguration(AutoConfigurations.of(
            DataSourceTransactionManagerAutoConfiguration.class,
            JooqAutoConfiguration.class,
            AuroraSecretsAutoConfiguration.class,
            AuroraJooqAutoConfiguration.class,
            AuroraFailoverAutoConfiguration.class,
            AuroraObservabilityAutoConfiguration.class
        ));

    @Test
    void shouldBackOffCleanlyWhenWriterJdbcUrlIsNotConfigured() {
        contextRunner.run(context -> {
            assertThat(context).hasNotFailed();
            assertThat(context).doesNotHaveBean(AuroraDmlExecutor.class);
            assertThat(context).doesNotHaveBean(AuroraFailoverRetryTemplate.class);
            assertThat(context).doesNotHaveBean(AuroraJooqAutoConfiguration.AuroraPoolHolder.class);
        });
    }

    @Test
    void shouldRejectNonPostgresJdbcUrlAtStartup() {
        contextRunner
            .withPropertyValues("enterprise.aurora.writer.jdbc-url=jdbc:mysql://localhost:3306/appdb")
            .run(context -> {
                assertThat(context).hasFailed();
                assertThat(context.getStartupFailure())
                    .hasRootCauseInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("Only PostgreSQL JDBC URLs");
            });
    }

    @Test
    void shouldCreateFailoverRetryTemplateViaBootTransactionManagerAutoConfigurationOrdering() {
        contextRunner
            .withBean(DataSource.class, () -> new DriverManagerDataSource("jdbc:postgresql://localhost:1/x"))
            .withPropertyValues("enterprise.aurora.writer.jdbc-url=jdbc:postgresql://localhost:1/x")
            .run(context -> {
                assertThat(context).hasNotFailed();
                assertThat(context).hasSingleBean(DataSourceTransactionManager.class);
                assertThat(context).hasSingleBean(AuroraFailoverRetryTemplate.class);
                assertThat(context).hasSingleBean(AuroraDmlExecutor.class);
            });
    }

    @Test
    void shouldFailFastWhenOnlyNonJdbcTransactionManagerExistsUnlessDisabled() {
        PlatformTransactionManager nonJdbcTxManager = new PlatformTransactionManager() {
            @Override
            public TransactionStatus getTransaction(TransactionDefinition definition) {
                return new SimpleTransactionStatus();
            }

            @Override
            public void commit(TransactionStatus status) {}

            @Override
            public void rollback(TransactionStatus status) {}
        };

        contextRunner
            .withBean(DataSource.class, () -> new DriverManagerDataSource("jdbc:postgresql://localhost:1/x"))
            .withBean("kafkaTransactionManager", PlatformTransactionManager.class, () -> nonJdbcTxManager)
            .withPropertyValues("enterprise.aurora.writer.jdbc-url=jdbc:postgresql://localhost:1/x")
            .run(context -> {
                assertThat(context).hasFailed();
                assertThat(context.getStartupFailure())
                    .hasRootCauseInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("No unique DataSourceTransactionManager targeting the Aurora DataSource");
            });

        // Opt-out via enterprise.aurora.failover.enabled=false allows Kafka-only service to start
        contextRunner
            .withBean(DataSource.class, () -> new DriverManagerDataSource("jdbc:postgresql://localhost:1/x"))
            .withBean("kafkaTransactionManager", PlatformTransactionManager.class, () -> nonJdbcTxManager)
            .withPropertyValues(
                "enterprise.aurora.writer.jdbc-url=jdbc:postgresql://localhost:1/x",
                "enterprise.aurora.failover.enabled=false"
            )
            .run(context -> {
                assertThat(context).hasNotFailed();
                assertThat(context).doesNotHaveBean(AuroraFailoverRetryTemplate.class);
            });
    }

    @Test
    void shouldFailFastWhenSecretsEnabledButAwsSdkIsMissing() {
        contextRunner
            .withClassLoader(new FilteredClassLoader(SecretsManagerClient.class))
            .withPropertyValues(
                "enterprise.aurora.writer.jdbc-url=jdbc:postgresql://localhost:5432/testdb",
                "enterprise.aurora.secrets.enabled=true",
                "enterprise.aurora.secrets.secret-id=prod/db/creds"
            )
            .run(context -> {
                assertThat(context).hasFailed();
                assertThat(context.getStartupFailure())
                    .hasRootCauseInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("no AuroraSecretProvider bean is available");
            });
    }

    @Test
    void shouldHandleMidStatementCommitPhaseRequiresNewAndNestedSavepointsAccurately() {
        var commitFailsOnce = new AtomicBoolean(false);
        var txManager = new AbstractPlatformTransactionManager() {
            @Override
            protected Object doGetTransaction() {
                return new Object();
            }

            @Override
            protected void doBegin(Object transaction, TransactionDefinition definition) {}

            @Override
            protected void doCommit(DefaultTransactionStatus status) {
                if (commitFailsOnce.compareAndSet(true, false)) {
                    throw new RuntimeException(new SQLException("Failover during COMMIT", "08007"));
                }
            }

            @Override
            protected void doRollback(DefaultTransactionStatus status) {}
        };
        txManager.setNestedTransactionAllowed(true);

        var template = new AuroraFailoverRetryTemplate(txManager, 3, Duration.ofMillis(1), Duration.ofMillis(10));

        // 1. Mid-statement 08007 inside action.get() IS safely retried by execute()
        var midStmtAttempts = new AtomicInteger(0);
        String midResult = template.execute(() -> {
            if (midStmtAttempts.incrementAndGet() < 2) {
                throw new RuntimeException(new SQLException("Mid-statement failover", "08007"));
            }
            return "RECOVERED_MID_STMT";
        });
        assertThat(midResult).isEqualTo("RECOVERED_MID_STMT");
        assertThat(midStmtAttempts.get()).isEqualTo(2);

        // 2. Commit-phase 08007 is NOT retried by execute() (prevents double-posting)
        commitFailsOnce.set(true);
        var commitAttempts = new AtomicInteger(0);
        assertThatThrownBy(() -> template.execute(() -> {
            commitAttempts.incrementAndGet();
            return "WROTE";
        })).hasRootCauseInstanceOf(SQLException.class);
        assertThat(commitAttempts.get()).isEqualTo(1);

        // 3. Inner REQUIRES_NEW commit prevents retry in BOTH execute() AND executeReadOnly()
        var requiresNewTx = new TransactionTemplate(txManager);
        requiresNewTx.setPropagationBehavior(TransactionDefinition.PROPAGATION_REQUIRES_NEW);

        var innerWriteAttempts = new AtomicInteger(0);
        assertThatThrownBy(() -> template.execute(() -> {
            innerWriteAttempts.incrementAndGet();
            requiresNewTx.executeWithoutResult(s -> {});
            throw new RuntimeException(new SQLException("Failover after inner commit", "08007"));
        })).hasRootCauseInstanceOf(SQLException.class);
        assertThat(innerWriteAttempts.get()).isEqualTo(1);

        var readOnlyInnerWriteAttempts = new AtomicInteger(0);
        assertThatThrownBy(() -> template.executeReadOnly(() -> {
            readOnlyInnerWriteAttempts.incrementAndGet();
            requiresNewTx.executeWithoutResult(s -> {});
            throw new RuntimeException(new SQLException("Failover after inner write inside readOnly", "08007"));
        })).hasRootCauseInstanceOf(SQLException.class);
        assertThat(readOnlyInnerWriteAttempts.get()).isEqualTo(1);

        // 4. Nested savepoint release (PROPAGATION_NESTED / jOOQ dsl.transaction) DOES NOT block retry
        var nestedTx = new TransactionTemplate(txManager);
        nestedTx.setPropagationBehavior(TransactionDefinition.PROPAGATION_NESTED);
        var nestedAttempts = new AtomicInteger(0);
        String nestedResult = template.execute(() -> {
            nestedTx.executeWithoutResult(s -> {}); // Nested savepoint release
            if (nestedAttempts.incrementAndGet() < 2) {
                throw new RuntimeException(new SQLException("Mid-statement failover after savepoint", "08007"));
            }
            return "RECOVERED_AFTER_NESTED";
        });
        assertThat(nestedResult).isEqualTo("RECOVERED_AFTER_NESTED");
        assertThat(nestedAttempts.get()).isEqualTo(2);

        // 5. Commit-phase 08007 IS retried by executeIdempotent()
        commitFailsOnce.set(true);
        var idempotentAttempts = new AtomicInteger(0);
        String idempotentResult = template.executeIdempotent(() -> {
            idempotentAttempts.incrementAndGet();
            return "IDEMPOTENT_OK";
        });
        assertThat(idempotentResult).isEqualTo("IDEMPOTENT_OK");
        assertThat(idempotentAttempts.get()).isEqualTo(2);
    }

    @Test
    void shouldFailFastWhenFailoverRetryCalledInsideActiveTransaction() {
        var template = new AuroraFailoverRetryTemplate(new DataSourceTransactionManager(), 3, Duration.ofMillis(1), Duration.ofMillis(10));
        TransactionSynchronizationManager.setActualTransactionActive(true);
        try {
            assertThatThrownBy(() -> template.execute(() -> "NEVER"))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("outside an active @Transactional boundary");
        } finally {
            TransactionSynchronizationManager.setActualTransactionActive(false);
        }
    }
}
