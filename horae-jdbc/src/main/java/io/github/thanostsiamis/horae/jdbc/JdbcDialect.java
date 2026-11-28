package io.github.thanostsiamis.horae.jdbc;

import java.util.Objects;

/** Vendor-specific SQL kept to one explicit, whitelisted strategy. */
public final class JdbcDialect {

    public static final JdbcDialect POSTGRESQL = new JdbcDialect("postgresql", " FOR UPDATE SKIP LOCKED");
    public static final JdbcDialect H2 = new JdbcDialect("h2", " FOR UPDATE SKIP LOCKED");
    public static final JdbcDialect MYSQL = new JdbcDialect("mysql", " FOR UPDATE SKIP LOCKED");
    public static final JdbcDialect SQLITE = new JdbcDialect("sqlite", "");

    private final String name;
    private final String claimLockSuffix;

    private JdbcDialect(String name, String claimLockSuffix) {
        this.name = Objects.requireNonNull(name, "name");
        this.claimLockSuffix = Objects.requireNonNull(claimLockSuffix, "claimLockSuffix");
    }

    public String name() {
        return name;
    }

    String claimLockSuffix() {
        return claimLockSuffix;
    }

    public String createIndexSql(String table, String columns) {
        return createIndexSql(table, columns, "horae_due_idx");
    }

    public String createIndexSql(String table, String columns, String indexName) {
        if (name.equals("mysql") || name.equals("mariadb")) {
            return "CREATE INDEX " + indexName + " ON " + table + " (" + columns + ")";
        }
        return "CREATE INDEX IF NOT EXISTS " + indexName + " ON " + table + " (" + columns + ")";
    }

    public static JdbcDialect of(String name) {
        return switch (name.toLowerCase()) {
            case "postgresql", "postgres" -> POSTGRESQL;
            case "h2" -> H2;
            case "mysql", "mariadb" -> MYSQL;
            case "sqlite" -> SQLITE;
            default -> throw new IllegalArgumentException("unsupported JDBC dialect: " + name);
        };
    }
}
