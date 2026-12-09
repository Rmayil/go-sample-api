package com.enterprise.aurora.jooq.config;

import com.zaxxer.hikari.HikariConfig;

@FunctionalInterface
public interface HikariConfigCustomizer {
    void customize(HikariConfig config, String poolName, boolean readOnly);
}
