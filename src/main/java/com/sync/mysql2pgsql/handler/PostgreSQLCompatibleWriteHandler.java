package com.sync.mysql2pgsql.handler;

import com.sync.mysql2pgsql.model.ColumnMetadata;
import com.sync.mysql2pgsql.model.TableMetadata;
import com.sync.mysql2pgsql.util.SqlUtils;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.sql.Connection;
import java.sql.ParameterMetaData;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Types;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import java.util.stream.Collectors;

/** PostgreSQL 和人大金仓共用的 INSERT / ON CONFLICT 写入逻辑。 */
abstract class PostgreSQLCompatibleWriteHandler implements InsertHandler, UpsertHandler {

    private static final Set<String> TEXT_COMPARISON_TYPES =
            Set.of("CHAR", "VARCHAR", "TINYTEXT", "TEXT", "MEDIUMTEXT", "LONGTEXT", "JSON", "ENUM", "SET");

    private final boolean overrideIdentity;

    PostgreSQLCompatibleWriteHandler(boolean overrideIdentity) {
        this.overrideIdentity = overrideIdentity;
    }

    @Override
    public String buildInsertSql(TableMetadata table) {
        return buildSql(table, writableColumns(table), false);
    }

    @Override
    public String buildUpsertSql(TableMetadata table) {
        return buildSql(table, writableColumns(table), true);
    }

    @Override
    public int executeInsert(Connection connection, TableMetadata table, ResultSet source) throws SQLException {
        return executeRow(connection, table, source, false);
    }

    @Override
    public int executeUpsert(Connection connection, TableMetadata table, ResultSet source) throws SQLException {
        return executeRow(connection, table, source, true);
    }

    @Override
    public int executeBatchInsert(Connection connection, TableMetadata table, ResultSet source, int batchSize)
            throws SQLException {
        return executeBatch(connection, table, source, batchSize, false);
    }

    @Override
    public int executeBatchUpsert(Connection connection, TableMetadata table, ResultSet source, int batchSize)
            throws SQLException {
        return executeBatch(connection, table, source, batchSize, true);
    }

    @Override
    public boolean supportsBatchInsert() {
        return true;
    }

    @Override
    public boolean supportsBatchUpsert() {
        return true;
    }

    public static boolean isWritable(ColumnMetadata column) {
        String expression = column.getGenerationExpression();
        String type = column.getGenerationType();
        return (expression == null || expression.isBlank()) && (type == null || type.isBlank());
    }

    public static String truncateAtNul(String text) {
        int nul = text.indexOf('\0');
        return nul < 0 ? text : text.substring(0, nul);
    }

    public static List<String> primaryKeyColumns(TableMetadata table) {
        if (!table.isHasPrimaryKey()) {
            return List.of();
        }
        List<String> columns = table.getPrimaryKeyColumns();
        if (columns != null && !columns.isEmpty()) {
            return columns;
        }
        String column = table.getPrimaryKeyColumn();
        if (column != null && !column.isEmpty()) {
            return List.of(column);
        }
        throw new IllegalArgumentException("缺少主键列元数据: " + table.getFullTargetName());
    }

    public static List<ColumnMetadata> primaryKeyColumnMetadata(TableMetadata table) throws SQLException {
        List<ColumnMetadata> columns = new ArrayList<>();
        for (String key : primaryKeyColumns(table)) {
            columns.add(table.getColumns().stream()
                    .filter(column -> key.equals(column.getColumnName()))
                    .findFirst().orElseThrow(() -> new SQLException("缺少主键列元数据: " + key)));
        }
        return columns;
    }

    public void bindPrimaryKey(PreparedStatement statement, TableMetadata table, ResultSet source) throws SQLException {
        List<ColumnMetadata> columns = primaryKeyColumnMetadata(table);
        bindRow(statement, columns, source, binaryParameterMetadata(statement, columns));
    }

    private static List<ColumnMetadata> writableColumns(TableMetadata table) {
        return table.getColumns().stream().filter(PostgreSQLCompatibleWriteHandler::isWritable).toList();
    }

    private String buildSql(TableMetadata table, List<ColumnMetadata> columns, boolean upsert) {
        List<String> keys = upsert ? primaryKeyColumns(table) : List.of();
        String sql = "INSERT INTO " + SqlUtils.quoteIdentifier(table.getTargetSchema()) + "."
                + SqlUtils.quoteIdentifier(table.getTargetTable());
        if (!keys.isEmpty()) {
            sql += " AS sync_existing";
        }
        if (columns.isEmpty()) {
            sql += " DEFAULT VALUES";
        } else {
            String names = columns.stream().map(ColumnMetadata::getColumnName).map(SqlUtils::quoteIdentifier)
                    .collect(Collectors.joining(", "));
            String parameters = String.join(", ", Collections.nCopies(columns.size(), "?"));
            sql += " (" + names + ")";
            if (overrideIdentity) {
                sql += " OVERRIDING SYSTEM VALUE";
            }
            sql += " VALUES (" + parameters + ")";
        }

        if (keys.isEmpty()) {
            return sql;
        }

        sql += " ON CONFLICT (" + keys.stream().map(SqlUtils::quoteIdentifier).collect(Collectors.joining(", ")) + ")";
        List<ColumnMetadata> updates = columns.stream()
                .filter(column -> !keys.contains(column.getColumnName())).toList();
        if (updates.isEmpty()) {
            return sql + " DO NOTHING";
        }
        String assignments = updates.stream().map(ColumnMetadata::getColumnName).map(SqlUtils::quoteIdentifier)
                .map(column -> column + " = EXCLUDED." + column)
                .collect(Collectors.joining(", "));
        String changed = updates.stream().map(PostgreSQLCompatibleWriteHandler::changePredicate)
                .collect(Collectors.joining(" OR "));
        return sql + " DO UPDATE SET " + assignments + " WHERE " + changed;
    }

    private static String changePredicate(ColumnMetadata column) {
        String identifier = SqlUtils.quoteIdentifier(column.getColumnName());
        String dataType = column.getDataType();
        // 按 UTF-8 字节比较文本，避免排序规则忽略大小写，也兼容没有等值运算符的 JSON。
        boolean compareText = dataType != null && TEXT_COMPARISON_TYPES.contains(dataType.toUpperCase(Locale.ROOT));
        String existing = "sync_existing." + identifier;
        String incoming = "EXCLUDED." + identifier;
        if (compareText) {
            existing = "pg_catalog.convert_to(" + existing + "::text, 'UTF8')";
            incoming = "pg_catalog.convert_to(" + incoming + "::text, 'UTF8')";
        }
        return existing + " IS DISTINCT FROM " + incoming;
    }

    private int executeRow(Connection connection, TableMetadata table, ResultSet source, boolean upsert)
            throws SQLException {
        List<ColumnMetadata> columns = writableColumns(table);
        try (PreparedStatement statement = connection.prepareStatement(buildSql(table, columns, upsert))) {
            bindRow(statement, columns, source, binaryParameterMetadata(statement, columns));
            return statement.executeUpdate();
        }
    }

    private int executeBatch(Connection connection, TableMetadata table, ResultSet source, int batchSize, boolean upsert)
            throws SQLException {
        if (batchSize <= 0) {
            throw new IllegalArgumentException("批大小必须为正数");
        }

        List<ColumnMetadata> columns = writableColumns(table);
        int affected = 0;
        int pending = 0;
        try (PreparedStatement statement = connection.prepareStatement(buildSql(table, columns, upsert))) {
            ParameterMetaData parameters = binaryParameterMetadata(statement, columns);
            while (source.next()) {
                bindRow(statement, columns, source, parameters);
                statement.addBatch();
                if (++pending == batchSize) {
                    affected += countBatch(statement.executeBatch());
                    pending = 0;
                }
            }
            if (pending > 0) {
                affected += countBatch(statement.executeBatch());
            }
        }
        return affected;
    }

    ParameterMetaData binaryParameterMetadata(PreparedStatement statement, List<ColumnMetadata> columns)
            throws SQLException {
        return null;
    }

    private void bindRow(PreparedStatement statement, List<ColumnMetadata> columns, ResultSet source,
                         ParameterMetaData parameters) throws SQLException {
        for (int i = 0; i < columns.size(); i++) {
            ColumnMetadata column = columns.get(i);
            int parameter = i + 1;
            String sourceType = column.getDataType();
            Object value = readSourceValue(source, column.getColumnName(), sourceType);
            if (value == null) {
                statement.setNull(parameter, Types.OTHER);
            } else if ("BIT".equalsIgnoreCase(sourceType)) {
                bindBit(statement, parameter, bitValue(value, column));
            } else if (value instanceof String text) {
                // 让目标列解析 JSON、日期和时间等类型的文本输入。
                statement.setObject(parameter, truncateAtNul(text), Types.OTHER);
            } else if (value instanceof BigInteger integer) {
                statement.setBigDecimal(parameter, new BigDecimal(integer));
            } else if (value instanceof byte[] bytes) {
                bindBinary(statement, parameter, sourceType, bytes, parameters);
            } else {
                statement.setObject(parameter, value);
            }
        }
    }

    void bindBit(PreparedStatement statement, int parameter, String bits) throws SQLException {
        statement.setObject(parameter, bits, Types.OTHER);
    }

    void bindBinary(PreparedStatement statement, int parameter, String sourceType, byte[] bytes,
                    ParameterMetaData parameters) throws SQLException {
        statement.setBytes(parameter, bytes);
    }

    Object readSourceValue(ResultSet source, String column, String sourceType) throws SQLException {
        // TIME 可超过一天或为负值，java.sql.Time 也无法保留小数秒。
        if ("TIME".equalsIgnoreCase(sourceType) || "DATE".equalsIgnoreCase(sourceType)
                || "DATETIME".equalsIgnoreCase(sourceType)) {
            return source.getString(column);
        }
        return source.getObject(column);
    }

    private static String bitValue(Object value, ColumnMetadata column) throws SQLException {
        String bits;
        if (value instanceof byte[] bytes) {
            bits = new BigInteger(1, bytes).toString(2);
        } else if (value instanceof Boolean flag) {
            bits = flag ? "1" : "0";
        } else if (value instanceof Number number) {
            bits = Long.toBinaryString(number.longValue());
        } else {
            throw new SQLException("无法读取 MySQL BIT 列: " + column.getColumnName());
        }
        Integer width = column.getColumnSize();
        return width != null && width > bits.length() ? "0".repeat(width - bits.length()) + bits : bits;
    }

    private int countBatch(int[] results) throws SQLException {
        int affected = 0;
        for (int result : results) {
            if (result == PreparedStatement.EXECUTE_FAILED) {
                throw new SQLException(getName() + " 批量写入失败");
            }
            affected += result == PreparedStatement.SUCCESS_NO_INFO ? 1 : result;
        }
        return affected;
    }
}
