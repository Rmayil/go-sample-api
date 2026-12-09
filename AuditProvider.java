package com.enterprise.aurora.jooq.dml;

@FunctionalInterface
public interface AuditProvider {
    String getCurrentAuditor();
}
