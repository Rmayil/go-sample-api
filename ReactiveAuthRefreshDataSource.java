package com.enterprise.aurora.jooq.secrets;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.jdbc.datasource.DelegatingDataSource;

import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.SQLException;

public class ReactiveAuthRefreshDataSource extends DelegatingDataSource {

    private static final Logger log = LoggerFactory.getLogger(ReactiveAuthRefreshDataSource.class);

    private final AuroraCredentialRefresher refresher;

    public ReactiveAuthRefreshDataSource(DataSource targetDataSource, AuroraCredentialRefresher refresher) {
        super(targetDataSource);
        this.refresher = refresher;
    }

    @Override
    public Connection getConnection() throws SQLException {
        long generationBeforeAttempt = refresher.currentGeneration();
        try {
            return super.getConnection();
        } catch (SQLException ex) {
            if (AuthFailureDetector.isAuthenticationFailure(ex)) {
                log.warn("Aurora authentication failure detected (SQLState={}). Triggering reactive credential refresh.",
                    ex.getSQLState());

                if (refresher.refreshOnAuthFailure(generationBeforeAttempt)) {
                    return super.getConnection();
                }
            }
            throw ex;
        }
    }
}
