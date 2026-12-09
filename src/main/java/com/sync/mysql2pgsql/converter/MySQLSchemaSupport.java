package com.sync.mysql2pgsql.converter;

import com.sync.mysql2pgsql.model.ColumnMetadata;
import com.sync.mysql2pgsql.model.IndexMetadata;
import com.sync.mysql2pgsql.model.TableMetadata;
import com.sync.mysql2pgsql.util.SqlUtils;
import org.springframework.util.DigestUtils;

import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

final class MySQLSchemaSupport {
    private static final Pattern KDTS_IDENTIFIER = Pattern.compile("[^,.\"\\\\*\\p{Cntrl}]+");

    private MySQLSchemaSupport() {
    }

    static List<TableMetadata> findMissingTables(Connection target, List<TableMetadata> tables)
            throws SQLException {
        Map<String, List<TableMetadata>> bySchema = tables.stream()
                .collect(Collectors.groupingBy(TableMetadata::getTargetSchema, LinkedHashMap::new, Collectors.toList()));
        List<TableMetadata> missing = new ArrayList<>();
        try (PreparedStatement query = target.prepareStatement("""
                SELECT table_name FROM information_schema.tables
                 WHERE table_schema = ? AND table_type = 'BASE TABLE'
                """)) {
            for (Map.Entry<String, List<TableMetadata>> schema : bySchema.entrySet()) {
                query.setString(1, schema.getKey());
                Set<String> existing = new HashSet<>();
                try (ResultSet result = query.executeQuery()) {
                    while (result.next()) {
                        existing.add(result.getString(1));
                    }
                }
                schema.getValue().stream().filter(table -> !existing.contains(table.getTargetTable()))
                        .forEach(missing::add);
            }
        }
        return missing;
    }

    static void validateIdentifier(String name) throws SQLException {
        if (!KDTS_IDENTIFIER.matcher(name).matches() || name.getBytes(StandardCharsets.UTF_8).length > 63) {
            throw new SQLException("对象名超出当前 KDTS 映射支持范围 " + name);
        }
    }

    static boolean needsVendorIndexes(Connection source, List<TableMetadata> tables) throws SQLException {
        Map<String, Set<String>> selected = tables.stream().collect(Collectors.groupingBy(
                TableMetadata::getSourceDatabase, Collectors.mapping(TableMetadata::getSourceTable, Collectors.toSet())));
        try (PreparedStatement query = source.prepareStatement("""
                SELECT DISTINCT TABLE_NAME
                  FROM information_schema.statistics
                 WHERE TABLE_SCHEMA = ? AND (INDEX_TYPE NOT IN ('BTREE', 'FULLTEXT') OR SUB_PART IS NOT NULL)
                """)) {
            for (Map.Entry<String, Set<String>> schema : selected.entrySet()) {
                query.setString(1, schema.getKey());
                try (ResultSet rows = query.executeQuery()) {
                    while (rows.next()) {
                        if (schema.getValue().contains(rows.getString(1))) {
                            return true;
                        }
                    }
                }
            }
        }
        return false;
    }

    static void verifyTable(DatabaseMetaData sourceMetadata, DatabaseMetaData metadata, TableMetadata table)
            throws SQLException {
        verifyColumnsAndPrimaryKey(metadata, table);
        List<ForeignKeyColumn> sourceKeys = foreignKeyColumns(sourceMetadata, table.getSourceDatabase(), null,
                table.getSourceTable(), true);
        if (!sourceKeys.isEmpty()) {
            List<ForeignKeyColumn> targetKeys = foreignKeyColumns(metadata, null, table.getTargetSchema(),
                    table.getTargetTable(), false);
            if (sourceKeys.stream().anyMatch(key -> targetKeys.stream().noneMatch(key::matches))) {
                throw new SQLException("目标表缺少源表外键 " + table.getFullTargetName());
            }
        }
    }

    static void verifyColumnsAndPrimaryKey(DatabaseMetaData metadata, TableMetadata table) throws SQLException {
        Map<Integer, String> columns = new TreeMap<>();
        String escape = metadata.getSearchStringEscape();
        try (ResultSet result = metadata.getColumns(null, metadataPattern(table.getTargetSchema(), escape),
                metadataPattern(table.getTargetTable(), escape), "%")) {
            while (result.next()) {
                columns.put(result.getInt("ORDINAL_POSITION"), result.getString("COLUMN_NAME"));
            }
        }
        List<String> sourceColumns = table.getColumns().stream().map(ColumnMetadata::getColumnName).toList();
        if (sourceColumns.isEmpty() || !Set.copyOf(sourceColumns).equals(Set.copyOf(columns.values()))) {
            throw new SQLException("目标表的列与 MySQL 源定义不一致 " + table.getFullTargetName());
        }
        Map<Short, String> targetKey = new TreeMap<>();
        try (ResultSet result = metadata.getPrimaryKeys(null, table.getTargetSchema(), table.getTargetTable())) {
            while (result.next()) {
                targetKey.put(result.getShort("KEY_SEQ"), result.getString("COLUMN_NAME"));
            }
        }
        if (!table.getPrimaryKeyColumns().equals(List.copyOf(targetKey.values()))) {
            throw new SQLException("目标表的主键与 MySQL 源定义不一致 " + table.getFullTargetName());
        }
    }

    /**
     * 检测已有表的列类型错误映射
     * 主要检测 MySQL TINYINT(1) 被错误映射为 BIT(1) 的情况
     *
     * @param source MySQL 源连接
     * @param target 目标数据库连接
     * @param tables 要检测的表列表
     * @return 警告信息列表
     * @throws SQLException 查询失败
     */
    static List<String> getColumnWarnBadMappings(Connection source, Connection target, List<TableMetadata> tables)
            throws SQLException {
        List<String> warnings = new ArrayList<>();

        String sourceQuery = """
                SELECT COLUMN_NAME, DATA_TYPE, COLUMN_TYPE
                FROM information_schema.columns
                WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ?
                ORDER BY ORDINAL_POSITION
                """;

        String targetQuery = """
                SELECT COLUMN_NAME, DATA_TYPE
                FROM information_schema.columns
                WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ?
                ORDER BY ORDINAL_POSITION
                """;

        try (PreparedStatement sourceStmt = source.prepareStatement(sourceQuery);
             PreparedStatement targetStmt = target.prepareStatement(targetQuery)) {

            for (TableMetadata table : tables) {
                // 读取源表的列类型
                Map<String, ColumnTypeInfo> sourceTypes = new LinkedHashMap<>();
                sourceStmt.setString(1, table.getSourceDatabase());
                sourceStmt.setString(2, table.getSourceTable());
                try (ResultSet rs = sourceStmt.executeQuery()) {
                    while (rs.next()) {
                        String columnName = rs.getString("COLUMN_NAME");
                        sourceTypes.put(columnName,
                                new ColumnTypeInfo(rs.getString("DATA_TYPE"), rs.getString("COLUMN_TYPE")));
                    }
                }

                // 读取目标表的列类型
                Map<String, String> targetTypes = new LinkedHashMap<>();
                targetStmt.setString(1, table.getTargetSchema());
                targetStmt.setString(2, table.getTargetTable());
                try (ResultSet rs = targetStmt.executeQuery()) {
                    while (rs.next()) {
                        targetTypes.put(rs.getString("COLUMN_NAME"), rs.getString("DATA_TYPE"));
                    }
                }

                // 对比类型，检测 TINYINT → BIT(1) 的错误映射
                for (Map.Entry<String, ColumnTypeInfo> entry : sourceTypes.entrySet()) {
                    String columnName = entry.getKey();
                    String sourceDataType = entry.getValue().dataType;
                    String sourceColumnType = entry.getValue().columnType;
                    String targetDataType = targetTypes.get(columnName);

                    if (targetDataType != null && "tinyint".equalsIgnoreCase(sourceDataType)
                            && "bit".equalsIgnoreCase(targetDataType)) {
                        warnings.add(String.format(
                                "表 %s.%s 列 %s: 源类型 %s (MySQL), 目标类型 %s (错误映射，应为 SMALLINT)",
                                table.getTargetSchema(), table.getTargetTable(), columnName,
                                sourceColumnType, targetDataType));
                    }
                }
            }
        }

        return warnings;
    }

    private record ColumnTypeInfo(String dataType, String columnType) { }

    static void prepareIndexes(Connection source, Connection target, List<TableMetadata> tables)
            throws SQLException {
        try (PreparedStatement read = source.prepareStatement("""
                SELECT COLUMN_NAME, INDEX_TYPE, SUB_PART, COLLATION
                FROM information_schema.statistics
                WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ? AND INDEX_NAME = ?
                ORDER BY SEQ_IN_INDEX
                """);
             Statement ddl = target.createStatement()) {
            for (TableMetadata table : tables) {
                prepareTableIndexes(target.getMetaData(), read, ddl, table);
            }
        }
    }

    private static void prepareTableIndexes(DatabaseMetaData metadata, PreparedStatement read, Statement ddl,
                                            TableMetadata table) throws SQLException {
        if (table.getIndexes().isEmpty()) {
            return;
        }
        Map<String, Map<Short, String>> columns = new HashMap<>();
        Map<String, Boolean> unique = new HashMap<>();
        try (ResultSet index = metadata.getIndexInfo(null, table.getTargetSchema(), table.getTargetTable(), false, false)) {
            while (index.next()) {
                String name = index.getString("INDEX_NAME");
                String column = index.getString("COLUMN_NAME");
                if (name != null && column != null) {
                    columns.computeIfAbsent(name, unused -> new TreeMap<>())
                            .put(index.getShort("ORDINAL_POSITION"), column);
                    unique.put(name, !index.getBoolean("NON_UNIQUE"));
                }
            }
        }
        for (IndexMetadata sourceIndex : table.getIndexes()) {
            if ("FULLTEXT".equalsIgnoreCase(sourceIndex.getIndexType())) {
                continue;
            }
            String matching = columns.entrySet().stream()
                    .filter(entry -> unique.get(entry.getKey()) == sourceIndex.isUnique()
                            && sourceIndex.getColumns().equals(List.copyOf(entry.getValue().values())))
                    .map(Map.Entry::getKey)
                    .findFirst().orElse(null);
            if (matching == null) {
                restoreIndex(read, ddl, table, sourceIndex);
            } else {
                columns.remove(matching);
            }
        }
    }

    private static void restoreIndex(PreparedStatement read, Statement ddl, TableMetadata table, IndexMetadata index)
            throws SQLException {
        read.setString(1, table.getSourceDatabase());
        read.setString(2, table.getSourceTable());
        read.setString(3, index.getIndexName());
        List<String> columns = new ArrayList<>();
        try (ResultSet result = read.executeQuery()) {
            while (result.next()) {
                if (result.getString("COLUMN_NAME") == null || !"BTREE".equalsIgnoreCase(result.getString("INDEX_TYPE"))
                        || result.getObject("SUB_PART") != null) {
                    throw new SQLException("KDTS 未创建索引，无法自动补建其索引类型 "
                            + table.getFullTargetName() + "." + index.getIndexName());
                }
                String direction = "D".equals(result.getString("COLLATION")) ? " DESC" : " ASC";
                columns.add(SqlUtils.quoteIdentifier(result.getString("COLUMN_NAME")) + direction);
            }
        }
        if (columns.size() != index.getColumns().size() || columns.isEmpty()) {
            throw new SQLException("读取待补建索引失败 " + table.getFullSourceName() + "." + index.getIndexName());
        }
        String qualified = SqlUtils.quoteIdentifier(table.getTargetSchema()) + "." + SqlUtils.quoteIdentifier(table.getTargetTable());
        String unique = index.isUnique() ? "UNIQUE " : "";
        ddl.execute("CREATE " + unique + "INDEX " + SqlUtils.quoteIdentifier(restoredIndexName(table, index.getIndexName()))
                + " ON " + qualified + " (" + String.join(", ", columns) + ")");
    }

    static String restoredIndexName(TableMetadata table, String sourceIndex) {
        String key = table.getTargetTable() + "\n" + sourceIndex;
        return "idx_" + DigestUtils.md5DigestAsHex(key.getBytes(StandardCharsets.UTF_8));
    }

    private record ForeignKeyColumn(String column, short position, String referencedSchema,
                                    String referencedTable, String referencedColumn, short onUpdate, short onDelete) {
        boolean matches(ForeignKeyColumn other) {
            return column.equals(other.column) && position == other.position
                    && referencedSchema.equalsIgnoreCase(other.referencedSchema)
                    && referencedTable.equalsIgnoreCase(other.referencedTable)
                    && referencedColumn.equalsIgnoreCase(other.referencedColumn)
                    && onUpdate == other.onUpdate && onDelete == other.onDelete;
        }
    }

    private static List<ForeignKeyColumn> foreignKeyColumns(DatabaseMetaData metadata, String catalog, String schema,
                                                    String table, boolean source) throws SQLException {
        List<ForeignKeyColumn> columns = new ArrayList<>();
        try (ResultSet result = metadata.getImportedKeys(catalog, schema, table)) {
            while (result.next()) {
                String referencedSchema = source ? result.getString("PKTABLE_CAT")
                        : result.getString("PKTABLE_SCHEM");
                columns.add(new ForeignKeyColumn(result.getString("FKCOLUMN_NAME"), result.getShort("KEY_SEQ"),
                        referencedSchema, result.getString("PKTABLE_NAME"), result.getString("PKCOLUMN_NAME"),
                        result.getShort("UPDATE_RULE"), result.getShort("DELETE_RULE")));
            }
        }
        return columns;
    }

    private static String metadataPattern(String name, String escape) {
        return name.replace(escape, escape + escape).replace("_", escape + "_").replace("%", escape + "%");
    }
}
