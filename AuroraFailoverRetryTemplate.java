package com.enterprise.aurora.jooq.failover;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.transaction.ConfigurableTransactionManager;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionExecution;
import org.springframework.transaction.TransactionExecutionListener;
import org.springframework.transaction.support.TransactionSynchronizationManager;
import org.springframework.transaction.support.TransactionTemplate;

import java.sql.SQLException;
import java.time.Duration;
import java.util.Objects;
import java.util.concurrent.ThreadLocalRandom;
import java.util.function.Supplier;

/**
 * Retries transactional operations on AWS Aurora PostgreSQL failover with strict transaction-boundary enforcement:
 * <ul>
 *   <li>Must be called OUTSIDE an active {@code @Transactional} method; each attempt runs in a fresh {@link TransactionTemplate}.</li>
 *   <li>Registers a {@link TransactionExecutionListener} on the transaction manager to detect non-nested inner commits
 *       (e.g., {@code REQUIRES_NEW} or independent {@link TransactionTemplate} commits) during {@code action.get()}.
 *       Nested savepoint releases ({@code PROPAGATION_NESTED} / jOOQ {@code dsl.transaction(...)}) are ignored because
 *       they do not commit independently.</li>
 *   <li>Both {@link #execute(Supplier)} and {@link #executeReadOnly(Supplier)} respect {@code innerCommitAttempted}
 *       so a {@code REQUIRES_NEW} write inside a read-only outer transaction is never duplicated on retry.</li>
 *   <li><b>External side effects warning:</b> Do NOT perform non-idempotent external side effects (such as Kafka sends
 *       or HTTP calls) inside the callback of any method on this template—they will execute again on every retry attempt.</li>
 * </ul>
 */
public class AuroraFailoverRetryTemplate {

    private static final Logger log = LoggerFactory.getLogger(AuroraFailoverRetryTemplate.class);
    private static final String SQLSTATE_FAILOVER_SUCCESS = "08S02";
    private static final String SQLSTATE_TX_RESOLUTION_UNKNOWN = "08007";

    private enum RetryMode {
        STANDARD,
        READ_ONLY,
        IDEMPOTENT
    }

    private final TransactionTemplate writeTxTemplate;
    private final TransactionTemplate readOnlyTxTemplate;
    private final int maxAttempts;
    private final long initialBackoffMs;
    private final long maxBackoffMs;
    private final ThreadLocal<AttemptState> currentAttempt = new ThreadLocal<>();

    public AuroraFailoverRetryTemplate(
        PlatformTransactionManager transactionManager,
        int maxAttempts,
        Duration initialBackoff,
        Duration maxBackoff
    ) {
        Objects.requireNonNull(transactionManager, "transactionManager must not be null");
        if (maxAttempts < 1) {
            throw new IllegalArgumentException("maxAttempts must be >= 1");
        }
        Duration effectiveInitial = initialBackoff != null ? initialBackoff : Duration.ofMillis(250);
        Duration effectiveMax = maxBackoff != null ? maxBackoff : Duration.ofSeconds(5);
        if (effectiveInitial.isNegative() || effectiveMax.isNegative()) {
            throw new IllegalArgumentException("Backoff durations must not be negative");
        }

        if (transactionManager instanceof ConfigurableTransactionManager ctm) {
            ctm.addListener(new InnerCommitDetector());
        } else {
            log.warn(
                "PlatformTransactionManager ({}) does not implement ConfigurableTransactionManager; "
                    + "inner REQUIRES_NEW commit detection is disabled.",
                transactionManager.getClass().getName()
            );
        }

        this.writeTxTemplate = new TransactionTemplate(transactionManager);
        this.readOnlyTxTemplate = new TransactionTemplate(transactionManager);
        this.readOnlyTxTemplate.setReadOnly(true);

        this.maxAttempts = maxAttempts;
        this.initialBackoffMs = effectiveInitial.toMillis();
        this.maxBackoffMs = Math.max(this.initialBackoffMs, effectiveMax.toMillis());
    }

    /**
     * Executes inside a fresh read-write transaction per attempt.
     * Retries SQLState 08S02 and mid-statement 08007 ONLY when no non-nested inner commit was attempted.
     * Does NOT retry 08007 during outer COMMIT.
     * <p><b>Warning:</b> External side effects (Kafka, HTTP) inside {@code action} will be repeated on retry.
     */
    public <T> T execute(Supplier<T> action) {
        return doExecute(writeTxTemplate, action, RetryMode.STANDARD);
    }

    /**
     * Void variant of {@link #execute(Supplier)}.
     * <p><b>Warning:</b> External side effects (Kafka, HTTP) inside {@code action} will be repeated on retry.
     */
    public void executeVoid(Runnable action) {
        doExecute(writeTxTemplate, () -> {
            action.run();
            return null;
        }, RetryMode.STANDARD);
    }

    /**
     * Executes inside a fresh read-write transaction per attempt.
     * Retries 08S02 and ALL 08007 failures (including during outer COMMIT or after inner commits).
     * <p><b>Warning:</b> Caller MUST guarantee full idempotency (e.g. DB idempotency key) and avoid
     * non-idempotent external side effects (Kafka, HTTP) inside {@code action}.
     */
    public <T> T executeIdempotent(Supplier<T> action) {
        return doExecute(writeTxTemplate, action, RetryMode.IDEMPOTENT);
    }

    /**
     * Executes inside a fresh read-only transaction (routed to the Aurora Reader when configured).
     * Retries 08S02 and 08007, EXCEPT when a non-nested inner commit (e.g. {@code REQUIRES_NEW} write)
     * was attempted inside {@code action}.
     * <p><b>Warning:</b> External side effects (Kafka, HTTP) inside {@code action} will be repeated on retry.
     */
    public <T> T executeReadOnly(Supplier<T> action) {
        return doExecute(readOnlyTxTemplate, action, RetryMode.READ_ONLY);
    }

    private <T> T doExecute(TransactionTemplate txTemplate, Supplier<T> action, RetryMode mode) {
        if (TransactionSynchronizationManager.isActualTransactionActive()) {
            throw new IllegalStateException(
                "AuroraFailoverRetryTemplate must be called outside an active @Transactional boundary "
                    + "so each retry attempt runs in a fresh transaction."
            );
        }

        int attempt = 0;
        while (true) {
            attempt++;
            AttemptState state = new AttemptState();
            currentAttempt.set(state);
            try {
                return txTemplate.execute(status -> {
                    state.inAction = true;
                    try {
                        return action.get();
                    } catch (RuntimeException e) {
                        state.failedInAction = true;
                        throw e;
                    } finally {
                        state.inAction = false;
                    }
                });
            } catch (RuntimeException ex) {
                boolean isFailover = isSqlState(ex, SQLSTATE_FAILOVER_SUCCESS)
                    || isSqlState(ex, SQLSTATE_TX_RESOLUTION_UNKNOWN);

                boolean retryable = isFailover && switch (mode) {
                    case STANDARD -> !state.innerCommitAttempted
                        && (isSqlState(ex, SQLSTATE_FAILOVER_SUCCESS) || state.failedInAction);
                    case READ_ONLY -> !state.innerCommitAttempted;
                    case IDEMPOTENT -> true;
                };

                if (attempt >= maxAttempts || !retryable) {
                    throw ex;
                }
                long sleepMs = computeBackoffWithJitter(attempt);
                log.warn(
                    "Aurora failover detected (attempt {}/{}, mode={}, failedInAction={}, innerCommitAttempted={}). Retrying after {}ms.",
                    attempt, maxAttempts, mode, state.failedInAction, state.innerCommitAttempted, sleepMs
                );
                sleepQuietly(sleepMs);
            } finally {
                currentAttempt.remove();
            }
        }
    }

    private long computeBackoffWithJitter(int attempt) {
        if (initialBackoffMs == 0) {
            return 0;
        }
        int shift = Math.min(attempt - 1, 30);
        long exp = initialBackoffMs * (1L << shift);
        long capped = (exp < 0 || exp > maxBackoffMs) ? maxBackoffMs : exp;
        long half = capped / 2;
        return half + ThreadLocalRandom.current().nextLong(Math.max(1, capped - half + 1));
    }

    public static boolean isSqlState(Throwable throwable, String expectedState) {
        Throwable current = throwable;
        int depth = 0;
        while (current != null && depth++ < 15) {
            if (current instanceof SQLException sqlEx && expectedState.equals(sqlEx.getSQLState())) {
                return true;
            }
            current = current.getCause();
        }
        return false;
    }

    private void sleepQuietly(long millis) {
        if (millis <= 0) {
            return;
        }
        try {
            Thread.sleep(millis);
        } catch (InterruptedException ie) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Interrupted while waiting for Aurora failover retry", ie);
        }
    }

    private static final class AttemptState {
        boolean inAction;
        boolean failedInAction;
        boolean innerCommitAttempted;
    }

    private final class InnerCommitDetector implements TransactionExecutionListener {
        @Override
        public void beforeCommit(TransactionExecution transaction) {
            AttemptState state = currentAttempt.get();
            if (state != null && state.inAction && !transaction.isNested()) {
                state.innerCommitAttempted = true;
            }
        }
    }
}
