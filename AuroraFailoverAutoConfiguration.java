package com.enterprise.aurora.jooq.config;

import com.enterprise.aurora.jooq.failover.AuroraFailoverRetryTemplate;
import org.springframework.beans.factory.ListableBeanFactory;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.transaction.PlatformTransactionManager;

import javax.sql.DataSource;
import java.util.List;
import java.util.Map;

/**
 * Ordered AFTER DataSourceTransactionManagerAutoConfiguration so the JDBC PlatformTransactionManager
 * is guaranteed to be registered when @ConditionalOnBean is evaluated.
 * Can be disabled via {@code enterprise.aurora.failover.enabled=false}.
 */
@AutoConfiguration(
    after = AuroraJooqAutoConfiguration.class,
    afterName = "org.springframework.boot.jdbc.autoconfigure.DataSourceTransactionManagerAutoConfiguration"
)
@EnableConfigurationProperties(AuroraDbProperties.class)
@ConditionalOnProperty(prefix = "enterprise.aurora.writer", name = "jdbc-url")
@ConditionalOnProperty(
    prefix = "enterprise.aurora.failover",
    name = "enabled",
    havingValue = "true",
    matchIfMissing = true
)
@ConditionalOnBean({DataSource.class, PlatformTransactionManager.class})
public class AuroraFailoverAutoConfiguration {

    @Bean
    @ConditionalOnMissingBean
    public AuroraFailoverRetryTemplate auroraFailoverRetryTemplate(
        ListableBeanFactory beanFactory,
        DataSource auroraDataSource,
        AuroraDbProperties props
    ) {
        DataSourceTransactionManager txManager = resolveJdbcTransactionManager(
            beanFactory, auroraDataSource, props.failover()
        );
        return new AuroraFailoverRetryTemplate(
            txManager,
            props.failover().maxRetryAttempts(),
            props.failover().initialBackoff(),
            props.failover().maxBackoff()
        );
    }

    private DataSourceTransactionManager resolveJdbcTransactionManager(
        ListableBeanFactory beanFactory,
        DataSource auroraDataSource,
        AuroraDbProperties.FailoverConfig config
    ) {
        String explicitName = config.transactionManagerBeanName();
        if (explicitName != null && !explicitName.isBlank()) {
            PlatformTransactionManager tm = beanFactory.getBean(explicitName, PlatformTransactionManager.class);
            if (!(tm instanceof DataSourceTransactionManager dstm) || dstm.getDataSource() != auroraDataSource) {
                throw new IllegalStateException(
                    "Bean '" + explicitName + "' configured via enterprise.aurora.failover.transaction-manager-bean-name "
                        + "must be a DataSourceTransactionManager targeting the Aurora DataSource."
                );
            }
            return dstm;
        }

        Map<String, DataSourceTransactionManager> jdbcManagers =
            beanFactory.getBeansOfType(DataSourceTransactionManager.class);

        List<Map.Entry<String, DataSourceTransactionManager>> matching = jdbcManagers.entrySet().stream()
            .filter(e -> e.getValue().getDataSource() == auroraDataSource)
            .toList();

        if (matching.size() == 1) {
            return matching.getFirst().getValue();
        }
        for (var entry : matching) {
            if ("transactionManager".equals(entry.getKey())) {
                return entry.getValue();
            }
        }

        throw new IllegalStateException(
            "No unique DataSourceTransactionManager targeting the Aurora DataSource was found. "
                + "If your service also defines another TransactionManager (e.g. KafkaTransactionManager), "
                + "declare a DataSourceTransactionManager for Aurora and set "
                + "enterprise.aurora.failover.transaction-manager-bean-name (or set enterprise.aurora.failover.enabled=false)."
        );
    }
}
