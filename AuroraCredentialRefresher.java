package com.enterprise.aurora.jooq.secrets;

import com.zaxxer.hikari.HikariDataSource;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.ReentrantLock;

public class AuroraCredentialRefresher implements AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(AuroraCredentialRefresher.class);

    private final AuroraSecretProvider secretProvider;
    private final List<HikariDataSource> managedPools;
    private final AtomicReference<AuroraSecretProvider.DbCredentials> currentCredentials;
    private final Duration reactiveCooldown;
    private final ReentrantLock refreshLock = new ReentrantLock();
    private final AtomicLong credentialGeneration = new AtomicLong(0);
    private volatile Instant lastReactiveAttempt = Instant.EPOCH;
    private ScheduledExecutorService scheduler;

    public AuroraCredentialRefresher(
        AuroraSecretProvider secretProvider,
        List<HikariDataSource> managedPools,
        AuroraSecretProvider.DbCredentials initialCredentials,
        Duration reactiveCooldown
    ) {
        this.secretProvider = secretProvider;
        this.managedPools = List.copyOf(managedPools);
        this.currentCredentials = new AtomicReference<>(initialCredentials);
        this.reactiveCooldown = reactiveCooldown;
    }

    public long currentGeneration() {
        return credentialGeneration.get();
    }

    public synchronized void startScheduledRefresh(Duration interval) {
        if (scheduler != null) {
            return;
        }
        scheduler = Executors.newSingleThreadScheduledExecutor(
            Thread.ofVirtual().name("aurora-secret-rotator-").factory()
        );
        long intervalSeconds = Math.max(1, interval.toSeconds());
        scheduler.scheduleAtFixedRate(
            this::refreshIfRotated,
            intervalSeconds,
            intervalSeconds,
            TimeUnit.SECONDS
        );
    }

    public boolean refreshOnAuthFailure(long generationBeforeAttempt) {
        if (credentialGeneration.get() > generationBeforeAttempt) {
            return true;
        }
        refreshLock.lock();
        try {
            if (credentialGeneration.get() > generationBeforeAttempt) {
                return true;
            }
            Instant now = Instant.now();
            if (Duration.between(lastReactiveAttempt, now).compareTo(reactiveCooldown) < 0) {
                log.debug("Skipping reactive secret refresh; within cooldown window ({}s).",
                    reactiveCooldown.toSeconds());
                return false;
            }
            lastReactiveAttempt = now;
            return doRefresh();
        } finally {
            refreshLock.unlock();
        }
    }

    public boolean refreshIfRotated() {
        if (!refreshLock.tryLock()) {
            return false;
        }
        try {
            return doRefresh();
        } finally {
            refreshLock.unlock();
        }
    }

    private boolean doRefresh() {
        try {
            var latest = secretProvider.fetchCredentials();
            var previous = currentCredentials.get();

            if (latest.equals(previous)) {
                return false;
            }

            log.info("Detected AWS Aurora credential rotation for user '{}'. Refreshing {} pool(s).",
                latest.username(), managedPools.size());

            for (HikariDataSource pool : managedPools) {
                var configMxBean = pool.getHikariConfigMXBean();
                var poolMxBean = pool.getHikariPoolMXBean();

                if (configMxBean != null && poolMxBean != null) {
                    configMxBean.setUsername(latest.username());
                    configMxBean.setPassword(latest.password());
                    poolMxBean.softEvictConnections();
                }
            }

            currentCredentials.set(latest);
            credentialGeneration.incrementAndGet();
            log.info("Aurora connection pools rotated successfully.");
            return true;
        } catch (Exception ex) {
            log.error("Failed to refresh Aurora credentials from Secrets Manager.", ex);
            return false;
        }
    }

    @Override
    public synchronized void close() {
        if (scheduler != null) {
            scheduler.shutdownNow();
        }
    }
}
