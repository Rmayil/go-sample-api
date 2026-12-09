package com.enterprise.aurora.jooq.dml;

import com.enterprise.aurora.jooq.config.AuroraDbProperties.AuditConfig;
import org.jooq.*;
import org.jooq.impl.DSL;
import org.springframework.transaction.annotation.Transactional;

import java.sql.Statement;
import java.util.Collection;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Collectors;

public class AuroraDmlExecutor {

    private final DSLContext dsl;
    private final AuditProvider auditProvider;
    private final AuditConfig auditConfig;
    private final int defaultBatchSize;

    public AuroraDmlExecutor(
        DSLContext dsl,
        AuditProvider auditProvider,
        AuditConfig auditConfig,
        int defaultBatchSize
    ) {
        if (defaultBatchSize <= 0) {
            throw new IllegalArgumentException("defaultBatchSize must be > 0");
        }
        this.dsl = dsl;
        this.auditProvider = auditProvider;
        this.auditConfig = auditConfig != null ? auditConfig : new AuditConfig(false, "created_by", "updated_by");
        this.defaultBatchSize = defaultBatchSize;
    }

    @Transactional
    public <R extends UpdatableRecord<R>> R insert(R record) {
        Objects.requireNonNull(record, "Record must not be null");
        record.attach(dsl.configuration());
        record.insert();
        return record;
    }

    @Transactional
    public <R extends UpdatableRecord<R>> int batchInsert(Collection<R> records) {
        if (records == null || records.isEmpty()) {
            return 0;
        }
        int totalInserted = 0;
        List<R> recordList = List.copyOf(records);

        for (int i = 0; i < recordList.size(); i += defaultBatchSize) {
            List<R> chunk = recordList.subList(i, Math.min(i + defaultBatchSize, recordList.size()));
            int[] results = dsl.batchInsert(chunk).execute();
            for (int r : results) {
                if (r == Statement.SUCCESS_NO_INFO) {
                    totalInserted += 1;
                } else if (r > 0) {
                    totalInserted += r;
                }
            }
        }
        return totalInserted;
    }

    @Transactional
    public <R extends UpdatableRecord<R>> R update(R record) {
        Objects.requireNonNull(record, "Record must not be null");
        record.attach(dsl.configuration());
        record.update();
        return record;
    }

    @Transactional
    public <R extends Record> int updateWhere(
        Table<R> table,
        Map<? extends Field<?>, ?> values,
        Condition condition
    ) {
        requireValidCondition(condition);
        Map<Field<?>, Object> effectiveValues = new LinkedHashMap<>(values);

        if (auditConfig.enabled() && auditConfig.updatedByColumn() != null) {
            if (table.fields().length == 0) {
                throw new IllegalStateException(
                    "Auditing is enabled, but table '" + table.getName()
                        + "' has no jOOQ column metadata. Use generated jOOQ Table classes or a TableImpl with declared fields."
                );
            }
            Field<?> updatedByField = table.field(auditConfig.updatedByColumn());
            if (updatedByField != null && updatedByField.getType().equals(String.class)) {
                effectiveValues.putIfAbsent(updatedByField, auditProvider.getCurrentAuditor());
            }
        }

        return dsl.update(table)
            .set(effectiveValues)
            .where(condition)
            .execute();
    }

    @Transactional
    public <R extends UpdatableRecord<R>> int upsert(
        Table<R> table,
        R record,
        Collection<? extends Field<?>> conflictFields
    ) {
        Objects.requireNonNull(record, "Record must not be null");
        if (conflictFields == null || conflictFields.isEmpty()) {
            throw new IllegalArgumentException("conflictFields must not be null or empty for upsert.");
        }

        if (auditConfig.enabled()) {
            String auditor = auditProvider.getCurrentAuditor();
            setAuditFieldIfPresent(record, auditConfig.createdByColumn(), auditor);
            setAuditFieldIfPresent(record, auditConfig.updatedByColumn(), auditor);
        }

        Set<String> excludedFromUpdate = conflictFields.stream()
            .map(Field::getName)
            .collect(Collectors.toCollection(HashSet::new));

        if (table.getPrimaryKey() != null) {
            for (TableField<R, ?> pkField : table.getPrimaryKey().getFields()) {
                excludedFromUpdate.add(pkField.getName());
            }
        }
        if (auditConfig.createdByColumn() != null) {
            excludedFromUpdate.add(auditConfig.createdByColumn());
        }

        Map<Field<?>, Object> updateValues = new LinkedHashMap<>();
        for (Field<?> field : record.fields()) {
            if (record.changed(field) && !excludedFromUpdate.contains(field.getName())) {
                updateValues.put(field, record.get(field));
            }
        }

        if (updateValues.isEmpty()) {
            return dsl.insertInto(table)
                .set(record)
                .onConflict(conflictFields)
                .doNothing()
                .execute();
        }

        return dsl.insertInto(table)
            .set(record)
            .onConflict(conflictFields)
            .doUpdate()
            .set(updateValues)
            .execute();
    }

    @Transactional
    public <R extends Record> int deleteWhere(Table<R> table, Condition condition) {
        requireValidCondition(condition);
        return dsl.deleteFrom(table)
            .where(condition)
            .execute();
    }

    @Transactional(readOnly = true)
    public <R extends Record> Optional<R> findOne(Table<R> table, Condition condition) {
        return dsl.selectFrom(table)
            .where(condition)
            .fetchOptional();
    }

    public String currentAuditor() {
        return auditProvider.getCurrentAuditor();
    }

    @SuppressWarnings("unchecked")
    private void setAuditFieldIfPresent(Record record, String columnName, String value) {
        if (columnName == null || columnName.isBlank()) {
            return;
        }
        Field<?> field = record.field(columnName);
        if (field != null && field.getType().equals(String.class)) {
            record.set((Field<String>) field, value);
        }
    }

    private void requireValidCondition(Condition condition) {
        if (condition == null || condition.equals(DSL.trueCondition()) || condition.equals(DSL.noCondition())) {
            throw new DmlGuardrailException("Explicit WHERE condition is mandatory for update/delete operations.");
        }
    }
}
