package com.sync.mysql2pgsql.dialect;

import com.sync.mysql2pgsql.config.SyncProperties;
import com.sync.mysql2pgsql.handler.InsertHandler;
import com.sync.mysql2pgsql.handler.KingbaseWriteHandler;
import com.sync.mysql2pgsql.handler.UpsertHandler;
import com.sync.mysql2pgsql.model.ColumnMetadata;
import com.sync.mysql2pgsql.model.IndexMetadata;
import com.sync.mysql2pgsql.model.TableMetadata;
import com.sync.mysql2pgsql.util.SqlUtils;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;
import java.util.function.BooleanSupplier;
import java.util.stream.Collectors;

/** 人大金仓 V9 B0025 MySQL 兼容模式的目标方言。 */
public class KingbaseTargetDialect implements TargetDatabaseDialect {

    private final KingbaseWriteHandler writeHandler = new KingbaseWriteHandler();

    @Override
    public String getName() {
        return "Kingbase";
    }

    @Override
    public void prepareTargetDatabase(SyncProperties properties, BooleanSupplier hasSyncState) throws SQLException {
        KingbaseTargetDatabase.prepare(properties.getTarget(), properties.getKingbase(), hasSyncState);
    }

    @Override
    public String buildCreateSchemaSql(String schemaName) {
        return "CREATE SCHEMA IF NOT EXISTS " + quoteIdentifier(schemaName);
    }

    @Override
    public String buildCreateTableSql(TableMetadata table) {
        throw new UnsupportedOperationException("人大金仓建表由 KDTS 执行");
    }

    @Override
    public String buildCreateIndexSql(IndexMetadata index, TableMetadata table) {
        throw new UnsupportedOperationException("人大金仓索引结构迁移由 KDTS 执行");
    }

    @Override
    public String buildCreateTriggerSql(String triggerName, TableMetadata table, String triggerBody) {
        throw new UnsupportedOperationException("人大金仓触发器结构迁移由 KDTS 执行");
    }

    @Override
    public String buildAddColumnCommentSql(String schema, String table, String column, String comment) {
        return "COMMENT ON COLUMN " + qualifiedTable(schema, table) + "." + quoteIdentifier(column)
                + " IS " + quoteComment(comment);
    }

    @Override
    public String buildAddTableCommentSql(String schema, String table, String comment) {
        return "COMMENT ON TABLE " + qualifiedTable(schema, table) + " IS " + quoteComment(comment);
    }

    @Override
    public String buildUpdateSql(TableMetadata table) {
        List<String> keys = KingbaseWriteHandler.primaryKeyColumns(table);
        String predicate = primaryKeyPredicate(table, keys);
        String assignments = table.getColumns().stream().filter(KingbaseWriteHandler::isWritable)
                .map(ColumnMetadata::getColumnName).filter(column -> !keys.contains(column))
                .map(column -> quoteIdentifier(column) + " = ?")
                .collect(Collectors.joining(", "));
        if (assignments.isEmpty()) {
            throw new IllegalArgumentException("缺少可更新的非主键列: " + table.getFullTargetName());
        }
        return "UPDATE " + qualifiedTable(table.getTargetSchema(), table.getTargetTable())
                + " SET " + assignments + " WHERE " + predicate;
    }

    @Override
    public String buildDeleteSql(TableMetadata table) {
        return "DELETE FROM " + qualifiedTable(table.getTargetSchema(), table.getTargetTable())
                + " WHERE " + primaryKeyPredicate(table, KingbaseWriteHandler.primaryKeyColumns(table));
    }

    @Override
    public String buildTruncateSql(String schema, String table) {
        return "TRUNCATE TABLE " + qualifiedTable(schema, table);
    }

    @Override
    public String buildSelectAllSql(TableMetadata table, String orderByColumn) {
        return "SELECT * FROM " + qualifiedTable(table.getTargetSchema(), table.getTargetTable())
                + " ORDER BY " + quoteIdentifier(orderByColumn);
    }

    @Override
    public InsertHandler getInsertHandler() {
        return writeHandler;
    }

    @Override
    public UpsertHandler getUpsertHandler() {
        return writeHandler;
    }

    @Override
    public String normalizeSourceText(String value) {
        return KingbaseWriteHandler.truncateAtNul(value);
    }

    @Override
    public String quoteIdentifier(String identifier) {
        return SqlUtils.quoteIdentifier(identifier);
    }

    @Override
    public boolean supportsOnConflict() {
        return true;
    }

    @Override
    public boolean supportsTruncateCascade() {
        return true;
    }

    @Override
    public boolean requiresCompleteSync() {
        return true;
    }

    @Override
    public boolean adjustOwnedSequences(Connection connection, List<TableMetadata> tables) throws SQLException {
        KingbaseSequenceSupport.adjustOwnedSequences(connection, tables);
        return true;
    }

    @Override
    public String getConnectionInitSql() {
        // 金仓 MySQL 兼容模式不需要特殊的连接初始化
        return null;
    }

    @Override
    public void bindPrimaryKey(PreparedStatement statement, TableMetadata table, ResultSet source) throws SQLException {
        writeHandler.bindPrimaryKey(statement, table, source);
    }

    @Override
    public String buildPrimaryKeyPredicate(Connection connection, TableMetadata table) throws SQLException {
        List<ColumnMetadata> keys = KingbaseWriteHandler.primaryKeyColumnMetadata(table);
        List<String> names = keys.stream().map(ColumnMetadata::getColumnName).toList();
        if (keys.stream().noneMatch(column -> KingbaseWriteHandler.nativeBinaryType(column.getDataType()) != null)) {
            return primaryKeyPredicate(table, names);
        }

        String projection = names.stream().map(this::quoteIdentifier).collect(Collectors.joining(", "));
        String sql = "SELECT " + projection + " FROM " + qualifiedTable(table.getTargetSchema(), table.getTargetTable())
                + " WHERE 1 = 0";
        try (Statement statement = connection.createStatement(); ResultSet rows = statement.executeQuery(sql)) {
            ResultSetMetaData metadata = rows.getMetaData();
            List<String> comparisons = new ArrayList<>(keys.size());
            for (int index = 0; index < keys.size(); index++) {
                String binaryType = KingbaseWriteHandler.nativeBinaryType(metadata.getColumnTypeName(index + 1));
                String parameter = binaryType == null ? "?" : "CAST(? AS " + binaryType + ")";
                comparisons.add(quoteIdentifier(names.get(index)) + " = " + parameter);
            }
            return String.join(" AND ", comparisons);
        }
    }

    private String qualifiedTable(String schema, String table) {
        return quoteIdentifier(schema) + "." + quoteIdentifier(table);
    }

    private String primaryKeyPredicate(TableMetadata table, List<String> keys) {
        if (keys.isEmpty()) {
            throw new IllegalArgumentException("主键条件不能为空: " + table.getFullTargetName());
        }
        return keys.stream().map(key -> quoteIdentifier(key) + " = ?").collect(Collectors.joining(" AND "));
    }

    private String quoteComment(String comment) {
        return comment == null ? "NULL" : "E'" + comment.replace("\\", "\\\\").replace("'", "''") + "'";
    }
}
