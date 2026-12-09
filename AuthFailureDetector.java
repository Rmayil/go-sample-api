package com.enterprise.aurora.jooq.secrets;

import java.sql.SQLException;
import java.util.Set;

public final class AuthFailureDetector {

    private static final Set<String> PG_AUTH_SQL_STATES = Set.of("28P01", "28000");

    private AuthFailureDetector() {}

    public static boolean isAuthenticationFailure(Throwable throwable) {
        Throwable current = throwable;
        int depth = 0;

        while (current != null && depth++ < 15) {
            if (current instanceof SQLException sqlEx) {
                if (matchesAuthError(sqlEx)) {
                    return true;
                }
                SQLException next = sqlEx.getNextException();
                while (next != null) {
                    if (matchesAuthError(next)) {
                        return true;
                    }
                    next = next.getNextException();
                }
            }
            current = current.getCause();
        }
        return false;
    }

    private static boolean matchesAuthError(SQLException sqlEx) {
        String state = sqlEx.getSQLState();
        return state != null && PG_AUTH_SQL_STATES.contains(state);
    }
}
