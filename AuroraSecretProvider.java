package com.enterprise.aurora.jooq.secrets;

public interface AuroraSecretProvider {

    record DbCredentials(String username, String password) {
        @Override
        public String toString() {
            return "DbCredentials[username=" + username + ", password=***]";
        }
    }

    DbCredentials fetchCredentials();
}
