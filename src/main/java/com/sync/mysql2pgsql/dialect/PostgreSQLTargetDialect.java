package com.sync.mysql2pgsql.dialect;

import com.sync.mysql2pgsql.handler.InsertHandler;
import com.sync.mysql2pgsql.handler.UpsertHandler;
import com.sync.mysql2pgsql.handler.PostgreSQLKdtsWriteHandler;
import com.sync.mysql2pgsql.model.ColumnMetadata;
import com.sync.mysql2pgsql.model.IndexMetadata;
import com.sync.mysql2pgsql.model.TableMetadata;
import lombok.extern.slf4j.Slf4j;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;

/**
 * PostgreSQL 目标数据库方言
 * 实现 PostgreSQL 特定的 DDL 和 DML 生成
 */
@Slf4j
public class PostgreSQLTargetDialect implements TargetDatabaseDialect {

    private final PostgreSQLKdtsWriteHandler writeHandler = new PostgreSQLKdtsWriteHandler();

    @Override
    public String getName() {
        return "PostgreSQL";
    }

    // ========== DDL 生成 ==========

    @Override
    public String buildCreateSchemaSql(String schemaName) {
        return "CREATE SCHEMA IF NOT EXISTS " + quoteIdentifier(schemaName);
    }

    @Override
    public String buildCreateTableSql(TableMetadata table) {
        StringBuilder sql = new StringBuilder();
        sql.append("CREATE TABLE IF NOT EXISTS ")
           .append(quoteIdentifier(table.getTargetSchema()))
           .append(".")
           .append(quoteIdentifier(table.getTargetTable()))
           .append(" (\n");

        // 列定义（由 DDLConverter 生成，这里只是占位）
        // 实际使用时，Service 层会调用 DDLConverter 生成列定义
        List<String> columnDefs = new ArrayList<>();
        for (ColumnMetadata column : table.getColumns()) {
            // 这里简化处理，实际应由 DDLConverter 生成
            columnDefs.add("  " + quoteIdentifier(column.getColumnName()) + " " + column.getDataType());
        }

        sql.append(String.join(",\n", columnDefs));

        // 主键约束
        if (table.isHasPrimaryKey() && table.getPrimaryKeyColumns() != null
                && !table.getPrimaryKeyColumns().isEmpty()) {
            sql.append(",\n  PRIMARY KEY (");
            sql.append(table.getPrimaryKeyColumns().stream()
                    .map(this::quoteIdentifier)
                    .collect(Collectors.joining(", ")));
            sql.append(")");
        }

        sql.append("\n)");

        return sql.toString();
    }

    @Override
    public String buildCreateIndexSql(IndexMetadata index, TableMetadata table) {
        StringBuilder sql = new StringBuilder();

        if (index.isUnique()) {
            sql.append("CREATE UNIQUE INDEX IF NOT EXISTS ");
        } else {
            sql.append("CREATE INDEX IF NOT EXISTS ");
        }

        sql.append(quoteIdentifier(index.getIndexName()))
           .append(" ON ")
           .append(quoteIdentifier(table.getTargetSchema()))
           .append(".")
           .append(quoteIdentifier(table.getTargetTable()))
           .append(" (");

        sql.append(index.getColumns().stream()
                .map(this::quoteIdentifier)
                .collect(Collectors.joining(", ")));

        sql.append(")");

        return sql.toString();
    }

    @Override
    public String buildAddColumnCommentSql(String schema, String table, String column, String comment) {
        return String.format("COMMENT ON COLUMN %s.%s.%s IS %s",
                quoteIdentifier(schema),
                quoteIdentifier(table),
                quoteIdentifier(column),
                escapeSqlString(comment));
    }

    @Override
    public String buildAddTableCommentSql(String schema, String table, String comment) {
        return String.format("COMMENT ON TABLE %s.%s IS %s",
                quoteIdentifier(schema),
                quoteIdentifier(table),
                escapeSqlString(comment));
    }

    @Override
    public String buildCreateTriggerSql(String triggerName, TableMetadata table, String triggerBody) {
        return String.format("CREATE OR REPLACE TRIGGER %s\n%s",
                quoteIdentifier(triggerName),
                triggerBody);
    }

    // ========== DML 生成 ==========

    @Override
    public String buildUpdateSql(TableMetadata table) {
        StringBuilder sql = new StringBuilder();

        sql.append("UPDATE ")
           .append(quoteIdentifier(table.getTargetSchema()))
           .append(".")
           .append(quoteIdentifier(table.getTargetTable()))
           .append(" SET ");

        // 更新列（排除主键）
        Set<String> pkSet = new HashSet<>(table.getPrimaryKeyColumns());
        List<String> setClauses = new ArrayList<>();

        for (ColumnMetadata column : table.getColumns()) {
            String colName = column.getColumnName();
            if (!pkSet.contains(colName)) {
                setClauses.add(quoteIdentifier(colName) + " = ?");
            }
        }

        sql.append(String.join(", ", setClauses));

        // WHERE 子句（主键）
        sql.append(" WHERE ");
        List<String> whereClauses = new ArrayList<>();
        for (String pk : table.getPrimaryKeyColumns()) {
            whereClauses.add(quoteIdentifier(pk) + " = ?");
        }
        sql.append(String.join(" AND ", whereClauses));

        return sql.toString();
    }

    @Override
    public String buildDeleteSql(TableMetadata table) {
        StringBuilder sql = new StringBuilder();

        sql.append("DELETE FROM ")
           .append(quoteIdentifier(table.getTargetSchema()))
           .append(".")
           .append(quoteIdentifier(table.getTargetTable()))
           .append(" WHERE ");

        // WHERE 子句（主键）
        List<String> whereClauses = new ArrayList<>();
        for (String pk : table.getPrimaryKeyColumns()) {
            whereClauses.add(quoteIdentifier(pk) + " = ?");
        }
        sql.append(String.join(" AND ", whereClauses));

        return sql.toString();
    }

    @Override
    public String buildTruncateSql(String schema, String table) {
        return "TRUNCATE TABLE " + quoteIdentifier(schema) + "." + quoteIdentifier(table);
    }

    @Override
    public String buildSelectAllSql(TableMetadata table, String orderByColumn) {
        return String.format("SELECT * FROM %s.%s ORDER BY %s",
                quoteIdentifier(table.getTargetSchema()),
                quoteIdentifier(table.getTargetTable()),
                quoteIdentifier(orderByColumn));
    }

    // ========== Handler 获取 ==========

    @Override
    public InsertHandler getInsertHandler() {
        return writeHandler;
    }

    @Override
    public UpsertHandler getUpsertHandler() {
        return writeHandler;
    }

    @Override
    public boolean requiresCompleteSync() {
        return true;
    }

    @Override
    public String normalizeSourceText(String value) {
        return PostgreSQLKdtsWriteHandler.truncateAtNul(value);
    }

    @Override
    public void bindPrimaryKey(PreparedStatement statement, TableMetadata table, ResultSet sourceRow)
            throws SQLException {
        writeHandler.bindPrimaryKey(statement, table, sourceRow);
    }

    // ========== 工具方法 ==========

    @Override
    public String quoteIdentifier(String identifier) {
        if (identifier == null || identifier.isEmpty()) {
            throw new IllegalArgumentException("标识符不能为空");
        }
        return "\"" + identifier.replace("\"", "\"\"") + "\"";
    }

    @Override
    public boolean supportsOnConflict() {
        return true;
    }

    @Override
    public boolean supportsTruncateCascade() {
        return true;
    }

    // ========== Phase 2 新增：序列调整和连接初始化 ==========

    @Override
    public boolean adjustOwnedSequences(Connection connection, List<TableMetadata> tables) throws SQLException {
        if (tables == null || tables.isEmpty()) {
            return true;
        }

        log.info("开始调整 PostgreSQL 自增列的序列值，共 {} 个表", tables.size());

        List<SequenceColumn> sequenceColumns = findSequenceColumns(connection, tables);

        if (sequenceColumns.isEmpty()) {
            log.info("未发现需要调整的序列");
            return true;
        }

        int adjusted = 0;
        int failed = 0;
        for (SequenceColumn col : sequenceColumns) {
            try {
                if (adjustOneSequence(connection, col)) {
                    adjusted++;
                }
            } catch (SQLException e) {
                failed++;
                log.warn("调整序列失败: {}.{}.{}（序列 {}）- {}",
                        col.schema(), col.table(), col.column(), col.sequenceName(), e.getMessage());
                // 对于 PostgreSQL，序列调整失败不阻断流程
                // 如果需要严格模式，调用方会通过 requiresCompleteSync() 判断
            }
        }

        log.info("序列调整完成：检查 {} 个自增列，调整 {} 个，失败 {} 个",
                sequenceColumns.size(), adjusted, failed);

        return true;
    }

    @Override
    public String getConnectionInitSql() {
        // PostgreSQL KDTS 迁移需要设置此参数
        return "SET mysql2pgsql.synchronizing = 'on'";
    }

    /**
     * 查找表中所有由序列取号的列
     * - 直接查目标库目录，覆盖复合主键里的自增列、非主键的自增列
     * - pg_get_serial_sequence 的第一个参数按 SQL 规则解析，使用 format('%I.%I') 加引号处理大小写混合的表名
     * - 一次查询取全部表，避免每张表一次网络往返
     */
    private List<SequenceColumn> findSequenceColumns(Connection connection, List<TableMetadata> tables) throws SQLException {
        String findSql = """
                SELECT * FROM (
                    SELECT t.schema_name, t.table_name, a.attname AS column_name,
                           pg_get_serial_sequence(format('%I.%I', t.schema_name, t.table_name), a.attname) AS sequence_name
                    FROM unnest(?::text[], ?::text[]) AS t(schema_name, table_name)
                    JOIN pg_catalog.pg_namespace n ON n.nspname = t.schema_name
                    JOIN pg_catalog.pg_class c ON c.relnamespace = n.oid AND c.relname = t.table_name
                    JOIN pg_catalog.pg_attribute a ON a.attrelid = c.oid AND a.attnum > 0 AND NOT a.attisdropped
                ) s
                WHERE s.sequence_name IS NOT NULL
                """;

        List<SequenceColumn> sequenceColumns = new ArrayList<>();
        try (PreparedStatement stmt = connection.prepareStatement(findSql)) {
            stmt.setArray(1, connection.createArrayOf("text",
                    tables.stream().map(TableMetadata::getTargetSchema).toArray()));
            stmt.setArray(2, connection.createArrayOf("text",
                    tables.stream().map(TableMetadata::getTargetTable).toArray()));
            try (ResultSet rs = stmt.executeQuery()) {
                while (rs.next()) {
                    sequenceColumns.add(new SequenceColumn(
                            rs.getString(1),
                            rs.getString(2),
                            rs.getString(3),
                            rs.getString(4)
                    ));
                }
            }
        } catch (SQLException e) {
            log.error("查询自增列对应的序列失败: {}", e.toString());
            throw e;
        }

        return sequenceColumns;
    }

    /**
     * 把一个序列调到表中该列的最大值（之后不带 id 插入时取号为最大值 + 1）
     * - 表为空，或序列已经在最大值之后：不动（不往回调，不重用目标库已经发出去的号）
     * - pg_sequence_last_value 在序列还没取过号时返回 NULL，按 0 处理
     *
     * @return 是否执行了 setval
     */
    private boolean adjustOneSequence(Connection connection, SequenceColumn col) throws SQLException {
        // 查询表中该列的最大值
        String maxSql = "SELECT MAX(" + quoteIdentifier(col.column()) + ") FROM "
                + quoteIdentifier(col.schema()) + "." + quoteIdentifier(col.table());

        long maxValue;
        try (Statement stmt = connection.createStatement();
             ResultSet rs = stmt.executeQuery(maxSql)) {
            if (!rs.next()) {
                return false;
            }
            maxValue = rs.getLong(1);
            if (rs.wasNull()) {
                // 表为空或该列全是 NULL
                return false;
            }
        }

        // 只在最大值大于当前序列值时调整
        String setvalSql = """
                SELECT setval(p.seq, p.max_value, true)
                FROM (SELECT ?::regclass AS seq, ?::bigint AS max_value) p
                WHERE p.max_value > COALESCE(pg_sequence_last_value(p.seq), 0)
                """;

        try (PreparedStatement stmt = connection.prepareStatement(setvalSql)) {
            stmt.setString(1, col.sequenceName());
            stmt.setLong(2, maxValue);
            try (ResultSet rs = stmt.executeQuery()) {
                if (rs.next()) {
                    log.info("调整序列: {}.{}.{}（序列 {}）-> {}，下次取号 {}",
                            col.schema(), col.table(), col.column(), col.sequenceName(),
                            maxValue, maxValue + 1);
                    return true;
                }
            }
        }

        return false;
    }

    /**
     * 目标库里一个由序列取号的列（identity 或 serial）
     */
    private record SequenceColumn(String schema, String table, String column, String sequenceName) { }

    // ========== 工具方法 ==========
    private String escapeSqlString(String value) {
        if (value == null) {
            return "NULL";
        }
        return "'" + value.replace("'", "''") + "'";
    }
}
