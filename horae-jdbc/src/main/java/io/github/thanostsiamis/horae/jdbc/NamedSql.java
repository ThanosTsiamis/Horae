package io.github.thanostsiamis.horae.jdbc;

import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Minimal named-parameter binding for statements with many repeated placeholders.
 * Keeps the jdbc module free of Spring's NamedParameterJdbcTemplate while making
 * parameter order irrelevant — the bug that repeatedly bit complete().
 */
final class NamedSql {
    private static final Pattern PARAMETER = Pattern.compile(":([a-zA-Z][a-zA-Z0-9]*)");

    private final String sql;
    private final Map<String, List<Integer>> indexes = new HashMap<>();

    NamedSql(String named) {
        StringBuilder converted = new StringBuilder();
        int cursor = 0;
        int position = 1;
        Matcher matcher = PARAMETER.matcher(named);
        while (matcher.find()) {
            converted.append(named, cursor, matcher.start()).append('?');
            indexes.computeIfAbsent(matcher.group(1), ignored -> new ArrayList<>()).add(position++);
            cursor = matcher.end();
        }
        converted.append(named.substring(cursor));
        this.sql = converted.toString();
    }

    String sql() {
        return sql;
    }

    void setInt(PreparedStatement statement, String name, int value) throws SQLException {
        for (int index : indexes(name)) {
            statement.setInt(index, value);
        }
    }

    void setLong(PreparedStatement statement, String name, long value) throws SQLException {
        for (int index : indexes(name)) {
            statement.setLong(index, value);
        }
    }

    void setString(PreparedStatement statement, String name, String value) throws SQLException {
        for (int index : indexes(name)) {
            statement.setString(index, value);
        }
    }

    private List<Integer> indexes(String name) {
        List<Integer> found = indexes.get(name);
        if (found == null) {
            throw new IllegalArgumentException("unknown named parameter: " + name);
        }
        return found;
    }
}
