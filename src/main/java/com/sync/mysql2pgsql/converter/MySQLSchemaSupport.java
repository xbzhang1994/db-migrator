package com.sync.mysql2pgsql.converter;

import com.sync.mysql2pgsql.model.ColumnMetadata;
import com.sync.mysql2pgsql.model.IndexMetadata;
import com.sync.mysql2pgsql.model.TableMetadata;
import com.sync.mysql2pgsql.util.SqlUtils;
import lombok.extern.slf4j.Slf4j;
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
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

@Slf4j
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

    static boolean hasCrossDatabaseForeignKeys(Connection source, Set<String> databases) throws SQLException {
        try (PreparedStatement query = source.prepareStatement("""
                SELECT 1 FROM information_schema.KEY_COLUMN_USAGE
                 WHERE TABLE_SCHEMA = ? AND REFERENCED_TABLE_SCHEMA <> TABLE_SCHEMA LIMIT 1
                """)) {
            for (String database : databases) {
                query.setString(1, database);
                try (ResultSet result = query.executeQuery()) {
                    if (result.next()) {
                        return true;
                    }
                }
            }
        }
        return false;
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

    static void verifyTable(DatabaseMetaData sourceMetadata, DatabaseMetaData metadata, TableMetadata table,
                            boolean newlyCreated)
            throws SQLException {
        verifyTinyIntColumns(table, verifyColumns(metadata, table));
        List<String> primaryKey = readPrimaryKey(metadata, table);
        if (newlyCreated && primaryKey.isEmpty() && !table.getPrimaryKeyColumns().isEmpty()) {
            restorePrimaryKey(sourceMetadata.getConnection(), metadata, table);
            primaryKey = readPrimaryKey(metadata, table);
        }
        verifyPrimaryKey(table, primaryKey);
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

    static void verifyTinyIntColumns(DatabaseMetaData metadata, TableMetadata table) throws SQLException {
        if (table.getColumns().stream().anyMatch(MySQLSchemaSupport::isTinyInt)) {
            verifyTinyIntColumns(table, readColumnTypes(metadata, table));
        }
    }

    private static void verifyTinyIntColumns(TableMetadata table, Map<String, String> targetTypes) throws SQLException {
        for (ColumnMetadata column : table.getColumns()) {
            if (!isTinyInt(column)) {
                continue;
            }
            String sourceType = column.getDataType().toUpperCase(Locale.ROOT);
            String targetType = targetTypes.get(column.getColumnName());
            if (!supportsTinyInt(sourceType, targetType)) {
                throw new SQLException("金仓目标列无法保留 MySQL TINYINT 数值范围 "
                        + table.getFullTargetName() + "." + column.getColumnName()
                        + "，源类型 " + sourceType + "，目标类型 " + targetType);
            }
        }
    }

    private static boolean isTinyInt(ColumnMetadata column) {
        return "TINYINT".equalsIgnoreCase(column.getDataType())
                || "TINYINT UNSIGNED".equalsIgnoreCase(column.getDataType());
    }

    private static boolean supportsTinyInt(String sourceType, String targetType) {
        if (targetType == null) {
            return false;
        }
        return switch (targetType.toLowerCase(Locale.ROOT)) {
            case "int2", "smallint", "int4", "integer", "int8", "bigint" -> true;
            case "int1", "tinyint" -> sourceType.equals("TINYINT");
            case "uint1", "uint2", "uint4", "uint8", "tinyint unsigned", "smallint unsigned",
                    "integer unsigned", "bigint unsigned" -> sourceType.equals("TINYINT UNSIGNED");
            default -> false;
        };
    }

    static Map<String, String> verifyColumnsAndPrimaryKey(DatabaseMetaData metadata, TableMetadata table)
            throws SQLException {
        Map<String, String> columns = verifyColumns(metadata, table);
        verifyPrimaryKey(table, readPrimaryKey(metadata, table));
        return columns;
    }

    private static Map<String, String> verifyColumns(DatabaseMetaData metadata, TableMetadata table)
            throws SQLException {
        Map<String, String> columns = readColumnTypes(metadata, table);
        List<String> sourceColumns = table.getColumns().stream().map(ColumnMetadata::getColumnName).toList();
        if (sourceColumns.isEmpty() || !Set.copyOf(sourceColumns).equals(columns.keySet())) {
            throw new SQLException("目标表的列与 MySQL 源定义不一致 " + table.getFullTargetName());
        }
        return columns;
    }

    private static List<String> readPrimaryKey(DatabaseMetaData metadata, TableMetadata table) throws SQLException {
        Map<Short, String> targetKey = new TreeMap<>();
        try (ResultSet result = metadata.getPrimaryKeys(null, table.getTargetSchema(), table.getTargetTable())) {
            while (result.next()) {
                targetKey.put(result.getShort("KEY_SEQ"), result.getString("COLUMN_NAME"));
            }
        }
        return List.copyOf(targetKey.values());
    }

    private static void verifyPrimaryKey(TableMetadata table, List<String> key) throws SQLException {
        if (!table.getPrimaryKeyColumns().equals(key)) {
            throw new SQLException("目标表的主键与 MySQL 源定义不一致 " + table.getFullTargetName());
        }
    }

    // KDTS 可能已建表却未读出主键。只恢复本轮新建空表上的普通升序 B-tree 主键。
    private static void restorePrimaryKey(Connection source, DatabaseMetaData metadata, TableMetadata table)
            throws SQLException {
        Connection target = metadata.getConnection();
        if (target.getAutoCommit()) {
            throw new SQLException("补建主键需要结构同步事务 " + table.getFullTargetName());
        }
        List<String> columns = new ArrayList<>();
        try (PreparedStatement query = source.prepareStatement("""
                SELECT COLUMN_NAME, INDEX_TYPE, SUB_PART, COLLATION FROM information_schema.statistics
                WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ? AND INDEX_NAME = 'PRIMARY' ORDER BY SEQ_IN_INDEX
                """)) {
            query.setString(1, table.getSourceDatabase());
            query.setString(2, table.getSourceTable());
            try (ResultSet row = query.executeQuery()) {
                while (row.next()) {
                    if (!"BTREE".equalsIgnoreCase(row.getString("INDEX_TYPE")) || row.getObject("SUB_PART") != null
                            || !"A".equals(row.getString("COLLATION"))) {
                        throw new SQLException("不支持自动补建此主键 " + table.getFullSourceName());
                    }
                    columns.add(row.getString("COLUMN_NAME"));
                }
            }
        }
        if (!columns.equals(table.getPrimaryKeyColumns())) {
            throw new SQLException("主键元数据不一致，停止补建 " + table.getFullSourceName());
        }
        String qualified = SqlUtils.quoteIdentifier(table.getTargetSchema()) + "."
                + SqlUtils.quoteIdentifier(table.getTargetTable());
        try (Statement ddl = target.createStatement()) {
            ddl.execute("LOCK TABLE " + qualified + " IN ACCESS EXCLUSIVE MODE");
            if (!readPrimaryKey(metadata, table).isEmpty()) {
                throw new SQLException("等待锁期间目标主键已变更，停止补建 " + table.getFullTargetName());
            }
            try (ResultSet rows = ddl.executeQuery("SELECT 1 FROM " + qualified + " LIMIT 1")) {
                if (rows.next()) {
                    throw new SQLException("目标表已有数据，拒绝补建主键 " + table.getFullTargetName());
                }
            }
            String key = columns.stream().map(SqlUtils::quoteIdentifier).collect(Collectors.joining(", "));
            ddl.execute("ALTER TABLE " + qualified + " ADD PRIMARY KEY (" + key + ")");
            log.warn("KDTS 新建表缺少主键，已在结构事务内补建 {} {}", table.getFullTargetName(), columns);
        }
    }

    private static Map<String, String> readColumnTypes(DatabaseMetaData metadata, TableMetadata table)
            throws SQLException {
        Map<String, String> columns = new HashMap<>();
        String escape = metadata.getSearchStringEscape();
        try (ResultSet result = metadata.getColumns(null, metadataPattern(table.getTargetSchema(), escape),
                metadataPattern(table.getTargetTable(), escape), "%")) {
            while (result.next()) {
                columns.put(result.getString("COLUMN_NAME"), result.getString("TYPE_NAME"));
            }
        }
        return columns;
    }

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
