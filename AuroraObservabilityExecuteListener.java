package com.enterprise.aurora.jooq.listener;

import com.enterprise.aurora.jooq.config.AuroraDbProperties.ObservabilityConfig;
import io.micrometer.common.KeyValue;
import io.micrometer.observation.Observation;
import io.micrometer.observation.ObservationRegistry;
import org.jooq.ExecuteContext;
import org.jooq.ExecuteListener;
import org.jooq.ExecuteType;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.transaction.support.TransactionSynchronizationManager;

import java.time.Duration;

public class AuroraObservabilityExecuteListener implements ExecuteListener {

    private static final Logger log = LoggerFactory.getLogger(AuroraObservabilityExecuteListener.class);

    private static final String OBSERVATION_KEY = AuroraObservabilityExecuteListener.class.getName() + ".observation";
    private static final String EXEC_START_KEY = AuroraObservabilityExecuteListener.class.getName() + ".execStartNanos";

    private final ObservationRegistry registry;
    private final ObservabilityConfig config;
    private final boolean hasSeparateReader;

    public AuroraObservabilityExecuteListener(
        ObservationRegistry registry,
        ObservabilityConfig config,
        boolean hasSeparateReader
    ) {
        this.registry = registry;
        this.config = config;
        this.hasSeparateReader = hasSeparateReader;
    }

    @Override
    public void start(ExecuteContext ctx) {
        String nodeType = (hasSeparateReader && TransactionSynchronizationManager.isCurrentTransactionReadOnly())
            ? "reader"
            : "writer";
        String operation = resolveOperation(ctx.type());

        Observation observation = Observation.createNotStarted("aurora.jooq.query", registry)
            .contextualName("aurora " + operation)
            .lowCardinalityKeyValue("db.system.name", "postgresql")
            .lowCardinalityKeyValue("db.operation.name", operation)
            .lowCardinalityKeyValue("aurora.node", nodeType);

        observation.start();
        ctx.data(OBSERVATION_KEY, observation);
    }

    @Override
    public void executeStart(ExecuteContext ctx) {
        ctx.data(EXEC_START_KEY, System.nanoTime());

        Observation observation = (Observation) ctx.data(OBSERVATION_KEY);
        if (observation != null && config.includeSqlInSpans()) {
            String sql = resolveSql(ctx);
            if (sql != null) {
                observation.highCardinalityKeyValue(KeyValue.of("db.query.text", sql));
            }
        }
    }

    @Override
    public void executeEnd(ExecuteContext ctx) {
        Long startNanos = (Long) ctx.data(EXEC_START_KEY);
        if (startNanos != null) {
            Duration elapsed = Duration.ofNanos(System.nanoTime() - startNanos);
            if (elapsed.compareTo(config.slowQueryThreshold()) >= 0) {
                logSlowQuery(ctx, elapsed);
                Observation observation = (Observation) ctx.data(OBSERVATION_KEY);
                if (observation != null) {
                    observation.highCardinalityKeyValue("aurora.slow_query", "true");
                }
            }
        }
    }

    @Override
    public void exception(ExecuteContext ctx) {
        Observation observation = (Observation) ctx.data(OBSERVATION_KEY);
        if (observation != null) {
            Throwable error = ctx.sqlException() != null ? ctx.sqlException() : ctx.exception();
            if (error != null) {
                observation.error(error);
            }
        }
    }

    @Override
    public void end(ExecuteContext ctx) {
        Observation observation = (Observation) ctx.data(OBSERVATION_KEY);
        if (observation != null) {
            observation.stop();
        }
    }

    private void logSlowQuery(ExecuteContext ctx, Duration elapsed) {
        String node = (hasSeparateReader && TransactionSynchronizationManager.isCurrentTransactionReadOnly())
            ? "READER"
            : "WRITER";
        if (config.logSqlOnSlowQuery()) {
            log.warn("Slow Aurora query detected [duration={}ms, node={}, type={}]: {}",
                elapsed.toMillis(), node, ctx.type(), resolveSql(ctx));
        } else {
            log.warn("Slow Aurora query detected [duration={}ms, node={}, type={}] (SQL redacted; set log-sql-on-slow-query=true to inspect)",
                elapsed.toMillis(), node, ctx.type());
        }
    }

    private String resolveSql(ExecuteContext ctx) {
        if (ctx.sql() != null) {
            return ctx.sql();
        }
        String[] batchSql = ctx.batchSQL();
        if (batchSql != null && batchSql.length > 0) {
            return batchSql[0] + " [batch size=" + batchSql.length + "]";
        }
        return null;
    }

    private String resolveOperation(ExecuteType type) {
        return type != null ? type.name().toLowerCase() : "other";
    }
}
