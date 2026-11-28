package io.github.thanostsiamis.horae.jdbc;

import java.sql.Connection;
import java.sql.SQLException;

/** Connection cleanup shared by the store and its claim helper. */
final class JdbcConnections {
    private JdbcConnections() {
    }

    static void closeQuietly(Connection connection) {
        if (connection != null) {
            try {
                connection.close();
            } catch (SQLException ignored) {
                // nothing useful to do while unwinding
            }
        }
    }

    static void rollbackQuietly(Connection connection) {
        if (connection != null) {
            try {
                connection.rollback();
            } catch (SQLException ignored) {
                // preserve the original failure
            }
        }
    }

    static void resetAutoCommitQuietly(Connection connection) {
        if (connection != null) {
            try {
                connection.setAutoCommit(true);
            } catch (SQLException ignored) {
                // pooled connections may already be closed
            }
        }
    }
}
