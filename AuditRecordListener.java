package com.enterprise.aurora.jooq.listener;

import com.enterprise.aurora.jooq.config.AuroraDbProperties.AuditConfig;
import com.enterprise.aurora.jooq.dml.AuditProvider;
import org.jooq.Field;
import org.jooq.Record;
import org.jooq.RecordContext;
import org.jooq.RecordListener;

public class AuditRecordListener implements RecordListener {

    private final AuditProvider auditProvider;
    private final AuditConfig config;

    public AuditRecordListener(AuditProvider auditProvider, AuditConfig config) {
        this.auditProvider = auditProvider;
        this.config = config;
    }

    @Override
    public void insertStart(RecordContext ctx) {
        String auditor = auditProvider.getCurrentAuditor();
        setIfPresent(ctx.record(), config.createdByColumn(), auditor);
        setIfPresent(ctx.record(), config.updatedByColumn(), auditor);
    }

    @Override
    public void updateStart(RecordContext ctx) {
        String auditor = auditProvider.getCurrentAuditor();
        setIfPresent(ctx.record(), config.updatedByColumn(), auditor);
    }

    @SuppressWarnings("unchecked")
    private void setIfPresent(Record record, String columnName, String value) {
        if (record == null || columnName == null || columnName.isBlank()) {
            return;
        }
        Field<?> field = record.field(columnName);
        if (field != null && field.getType().equals(String.class)) {
            record.set((Field<String>) field, value);
        }
    }
}
