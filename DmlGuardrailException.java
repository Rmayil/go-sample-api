package com.enterprise.aurora.jooq.dml;

public class DmlGuardrailException extends RuntimeException {
    public DmlGuardrailException(String message) {
        super(message);
    }
}
