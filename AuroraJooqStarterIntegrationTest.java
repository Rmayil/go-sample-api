package com.enterprise.aurora.jooq;

import com.enterprise.aurora.jooq.dml.AuditProvider;
import com.enterprise.aurora.jooq.dml.AuroraDmlExecutor;
import com.enterprise.aurora.jooq.dml.DmlGuardrailException;
import com.enterprise.aurora.jooq.failover.AuroraFailoverRetryTemplate;
import com.enterprise.aurora.jooq.secrets.AuroraCredentialRefresher;
import io.micrometer.observation.tck.TestObservationRegistry;
import io.micrometer.observation.tck.TestObservationRegistryAssert;
import org.jooq.DSLContext;
import org.jooq.Record;
import org.jooq.TableField;
import org.jooq.exception.DataAccessException;
import org.jooq.impl.DSL;
import org.jooq.impl.SQLDataType;
import org.jooq.impl.TableImpl;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Primary;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.transaction.annotation.Transactional;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.localstack.LocalStackContainer;
import org.testcontainers.postgresql.PostgreSQLContainer;
import org.testcontainers.utility.DockerImageName;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.secretsmanager.SecretsManagerClient;
import software.amazon.awssdk.services.secretsmanager.model.CreateSecretRequest;
import software.amazon.awssdk.services.secretsmanager.model.PutSecretValueRequest;

import java.sql.DriverManager;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@Testcontainers
@SpringBootTest(classes = {
    AuroraJooqStarterIntegrationTest.TestApp.class,
    AuroraJooqStarterIntegrationTest.TestInfraConfig.class
})
class AuroraJooqStarterIntegrationTest {

    private static final String SECRET_ID = "test/aurora/appdb-creds";
    private static final String INITIAL_USER = "app_user_v1";
    private static final String INITIAL_PASS = "InitialPass123!";
    private static final String ROTATED_USER = "app_user_v2";
    private static final String ROTATED_PASS = "RotatedPass456!";

    @Container
    static final PostgreSQLContainer writerDb = new PostgreSQLContainer("postgres:17-alpine")
        .withDatabaseName("appdb")
        .withUsername(INITIAL_USER)
        .withPassword(INITIAL_PASS);

    @Container
    static final PostgreSQLContainer readerDb = new PostgreSQLContainer("postgres:17-alpine")
        .withDatabaseName("appdb")
        .withUsername(INITIAL_USER)
        .withPassword(INITIAL_PASS);

    @Container
    static final LocalStackContainer localstack = new LocalStackContainer(
        DockerImageName.parse("localstack/localstack:4.0")
    ).withServices("secretsmanager");

    private static SecretsManagerClient testSecretsClient;

    static final class AccountsTable extends TableImpl<Record> {
        static final AccountsTable ACCOUNTS = new AccountsTable();

        final TableField<Record, Long> ID = createField(DSL.name("id"), SQLDataType.BIGINT.nullable(false), this);
        final TableField<Record, String> NODE_MARKER = createField(DSL.name("node_marker"), SQLDataType.VARCHAR(50).nullable(false), this);
        final TableField<Record, String> CREATED_BY = createField(DSL.name("created_by"), SQLDataType.VARCHAR(50), this);
        final TableField<Record, String> UPDATED_BY = createField(DSL.name("updated_by"), SQLDataType.VARCHAR(50), this);

        AccountsTable() {
            super(DSL.name("accounts"));
        }
    }

    private static final AccountsTable ACCOUNTS = AccountsTable.ACCOUNTS;

    @Autowired
    private AuroraDmlExecutor dmlExecutor;

    @Autowired
    private AuroraFailoverRetryTemplate failoverRetryTemplate;

    @Autowired
    private DSLContext dsl;

    @Autowired
    private AuroraCredentialRefresher credentialRefresher;

    @Autowired
    private TestObservationRegistry observationRegistry;

    @Autowired
    private TransactionalTestHelper txHelper;

    @BeforeAll
    static void bootstrapInfra() throws Exception {
        testSecretsClient = SecretsManagerClient.builder()
            .endpointOverride(localstack.getEndpoint())
            .credentialsProvider(StaticCredentialsProvider.create(
                AwsBasicCredentials.create(localstack.getAccessKey(), localstack.getSecretKey())
            ))
            .region(Region.of(localstack.getRegion()))
            .build();

        testSecretsClient.createSecret(CreateSecretRequest.builder()
            .name(SECRET_ID)
            .secretString("""
                {"username":"%s","password":"%s"}
                """.formatted(INITIAL_USER, INITIAL_PASS))
            .build());

        initDatabase(writerDb, "WRITER_NODE");
        initDatabase(readerDb, "READER_NODE");
    }

    private static void initDatabase(PostgreSQLContainer db, String marker) throws Exception {
        try (var conn = DriverManager.getConnection(db.getJdbcUrl(), db.getUsername(), db.getPassword());
             var stmt = conn.createStatement()) {
            stmt.execute("""
                CREATE TABLE accounts (
                    id BIGINT PRIMARY KEY,
                    node_marker VARCHAR(50) NOT NULL,
                    created_by VARCHAR(50),
                    updated_by VARCHAR(50)
                )
                """);
            stmt.execute("INSERT INTO accounts (id, node_marker, created_by) VALUES (1, '" + marker + "', 'SEED')");
            stmt.execute("CREATE ROLE " + ROTATED_USER + " WITH LOGIN PASSWORD '" + ROTATED_PASS + "'");
            stmt.execute("GRANT ALL PRIVILEGES ON ALL TABLES IN SCHEMA public TO " + ROTATED_USER);
        }
    }

    @DynamicPropertySource
    static void registerProperties(DynamicPropertyRegistry registry) {
        registry.add("enterprise.aurora.writer.jdbc-url", writerDb::getJdbcUrl);
        registry.add("enterprise.aurora.reader.jdbc-url", readerDb::getJdbcUrl);
        registry.add("enterprise.aurora.secrets.enabled", () -> "true");
        registry.add("enterprise.aurora.secrets.secret-id", () -> SECRET_ID);
        registry.add("enterprise.aurora.secrets.region", localstack::getRegion);
        registry.add("enterprise.aurora.guardrails.block-blind-updates-and-deletes", () -> "true");
        registry.add("enterprise.aurora.audit.enabled", () -> "true");
        registry.add("enterprise.aurora.observability.enabled", () -> "true");
        registry.add("enterprise.aurora.observability.include-sql-in-spans", () -> "true");
        registry.add("enterprise.aurora.observability.slow-query-threshold", () -> "50ms");
    }

    @BeforeEach
    void clearObservations() {
        observationRegistry.clear();
    }

    @Test
    void shouldRouteReadOnlyTransactionsToReaderAndWriteTransactionsToWriter() {
        String readerMarker = failoverRetryTemplate.executeReadOnly(() ->
            dsl.select(ACCOUNTS.NODE_MARKER).from(ACCOUNTS).where(ACCOUNTS.ID.eq(1L)).fetchOne(ACCOUNTS.NODE_MARKER)
        );
        assertThat(readerMarker).isEqualTo("READER_NODE");

        String writerMarker = txHelper.readInWriteTransaction();
        assertThat(writerMarker).isEqualTo("WRITER_NODE");
    }

    @Test
    void shouldAllowValidUpdatesAndStampUpdatedByAuditColumn() {
        int updated = dmlExecutor.updateWhere(ACCOUNTS, Map.of(ACCOUNTS.NODE_MARKER, "UPDATED_WRITER"), ACCOUNTS.ID.eq(1L));
        assertThat(updated).isEqualTo(1);

        Record row = txHelper.fetchWriterRow();
        assertThat(row.get(ACCOUNTS.NODE_MARKER)).isEqualTo("UPDATED_WRITER");
        assertThat(row.get(ACCOUNTS.UPDATED_BY)).isEqualTo("TEST_AUDITOR");

        dmlExecutor.updateWhere(ACCOUNTS, Map.of(ACCOUNTS.NODE_MARKER, "WRITER_NODE"), ACCOUNTS.ID.eq(1L));
    }

    @Test
    void shouldFailLoudlyWhenAuditingUpdateWhereOnPlainTableWithoutMetadata() {
        var plainTable = DSL.table("accounts");
        assertThatThrownBy(() -> dmlExecutor.updateWhere(
            plainTable, Map.of(ACCOUNTS.NODE_MARKER, "X"), ACCOUNTS.ID.eq(1L)
        ))
            .isInstanceOf(IllegalStateException.class)
            .hasMessageContaining("has no jOOQ column metadata");
    }

    @Test
    void shouldBlockBlindUpdatesAndDeletesAtWrapperAndJooqAstBoundaries() {
        assertThatThrownBy(() -> dmlExecutor.updateWhere(
            ACCOUNTS, Map.of(ACCOUNTS.NODE_MARKER, "HACKED"), DSL.trueCondition()
        ))
            .isInstanceOf(DmlGuardrailException.class);

        assertThatThrownBy(() -> dmlExecutor.deleteWhere(ACCOUNTS, null))
            .isInstanceOf(DmlGuardrailException.class);

        assertThatThrownBy(() -> dsl.deleteFrom(ACCOUNTS).execute())
            .isInstanceOf(DataAccessException.class);
    }

    @Test
    void shouldEmitOtelCompliantMicrometerObservations() {
        dmlExecutor.findOne(ACCOUNTS, ACCOUNTS.ID.eq(1L));

        TestObservationRegistryAssert.assertThat(observationRegistry)
            .hasObservationWithNameEqualTo("aurora.jooq.query")
            .that()
            .hasLowCardinalityKeyValue("db.system.name", "postgresql")
            .hasLowCardinalityKeyValue("db.operation.name", "read")
            .hasLowCardinalityKeyValue("aurora.node", "reader")
            .hasHighCardinalityKeyValueWithKey("db.query.text")
            .hasBeenStarted()
            .hasBeenStopped();
    }

    @Test
    void shouldRotateCredentialsWithZeroDowntimeWhenSecretChanges() {
        assertThat(txHelper.currentDbUserWriter()).isEqualTo(INITIAL_USER);

        testSecretsClient.putSecretValue(PutSecretValueRequest.builder()
            .secretId(SECRET_ID)
            .secretString("""
                {"username":"%s","password":"%s"}
                """.formatted(ROTATED_USER, ROTATED_PASS))
            .build());

        credentialRefresher.refreshIfRotated();

        assertThat(txHelper.currentDbUserWriter()).isEqualTo(ROTATED_USER);
        assertThat(txHelper.currentDbUserReader()).isEqualTo(ROTATED_USER);
    }

    @SpringBootApplication
    static class TestApp {}

    @TestConfiguration
    static class TestInfraConfig {

        @Bean
        @Primary
        SecretsManagerClient localstackSecretsClient() {
            return testSecretsClient;
        }

        @Bean
        @Primary
        TestObservationRegistry testObservationRegistry() {
            return TestObservationRegistry.create();
        }

        @Bean
        AuditProvider testAuditProvider() {
            return () -> "TEST_AUDITOR";
        }

        @Bean
        TransactionalTestHelper transactionalTestHelper(DSLContext dsl) {
            return new TransactionalTestHelper(dsl);
        }
    }

    static class TransactionalTestHelper {
        private final DSLContext dsl;

        TransactionalTestHelper(DSLContext dsl) {
            this.dsl = dsl;
        }

        @Transactional
        public String readInWriteTransaction() {
            return dsl.select(ACCOUNTS.NODE_MARKER).from(ACCOUNTS).where(ACCOUNTS.ID.eq(1L)).fetchOne(ACCOUNTS.NODE_MARKER);
        }

        @Transactional
        public Record fetchWriterRow() {
            return dsl.selectFrom(ACCOUNTS).where(ACCOUNTS.ID.eq(1L)).fetchOne();
        }

        @Transactional
        public String currentDbUserWriter() {
            return dsl.fetchValue("SELECT current_user", String.class);
        }

        @Transactional(readOnly = true)
        public String currentDbUserReader() {
            return dsl.fetchValue("SELECT current_user", String.class);
        }
    }
}
