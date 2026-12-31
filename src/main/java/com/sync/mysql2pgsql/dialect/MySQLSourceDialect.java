package com.sync.mysql2pgsql.dialect;

import com.sync.mysql2pgsql.model.ColumnMetadata;
import com.sync.mysql2pgsql.model.IndexMetadata;
import com.sync.mysql2pgsql.model.TableMetadata;
import lombok.extern.slf4j.Slf4j;

import java.sql.*;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.stream.Collectors;

/**
 * MySQL 源数据库方言
 * 实现从 MySQL 读取元数据和数据的逻辑
 */
@Slf4j
public class MySQLSourceDialect implements SourceDatabaseDialect {

    // MySQL 系统数据库（内置过滤）
    private static final List<String> SYSTEM_DATABASES = List.of(
        "information_schema", "mysql", "performance_schema", "sys"
    );

    private final boolean ignoreFulltextIndexes;

    public MySQLSourceDialect() {
        this(false);
    }

    public MySQLSourceDialect(boolean ignoreFulltextIndexes) {
        this.ignoreFulltextIndexes = ignoreFulltextIndexes;
    }

    @Override
    public String getName() {
        return "MySQL";
    }

    @Override
    public List<String> getAllDatabases(Connection conn) throws SQLException {
        List<String> databases = new ArrayList<>();

        try (ResultSet rs = conn.getMetaData().getCatalogs()) {
            while (rs.next()) {
                String dbName = rs.getString("TABLE_CAT");

                // 过滤系统数据库
                if (!SYSTEM_DATABASES.contains(dbName.toLowerCase())) {
                    databases.add(dbName);
                }
            }
        }

        return databases;
    }

    @Override
    public List<String> getAllTables(Connection conn, String database) throws SQLException {
        List<String> tables = new ArrayList<>();
        DatabaseMetaData metaData = conn.getMetaData();

        try (ResultSet rs = metaData.getTables(database, null, "%", new String[]{"TABLE"})) {
            while (rs.next()) {
                String tableName = rs.getString("TABLE_NAME");
                tables.add(tableName);
            }
        }

        return tables;
    }

    @Override
    public TableMetadata getTableMetadata(Connection conn, String database, String table) throws SQLException {
        DatabaseMetaData metaData = conn.getMetaData();

        TableMetadata tableMetadata = TableMetadata.builder()
                .sourceDatabase(database)
                .sourceTable(table)
                .targetSchema(database)
                .targetTable(table)
                .build();

        List<ColumnMetadata> columns = new ArrayList<>();

        // 1. 获取列信息（基础）
        String escape = metaData.getSearchStringEscape();
        String tablePattern = table.replace(escape, escape + escape)
                .replace("_", escape + "_").replace("%", escape + "%");
        try (ResultSet rs = metaData.getColumns(database, null, tablePattern, "%")) {
            while (rs.next()) {
                ColumnMetadata column = ColumnMetadata.builder()
                        .columnName(rs.getString("COLUMN_NAME"))
                        .dataType(rs.getString("TYPE_NAME"))
                        .columnSize(rs.getInt("COLUMN_SIZE"))
                        .decimalDigits(rs.getObject("DECIMAL_DIGITS", Integer.class))
                        .nullable(rs.getInt("NULLABLE") == DatabaseMetaData.columnNullable)
                        .columnDefault(rs.getString("COLUMN_DEF"))
                        .comment(rs.getString("REMARKS"))
                        .isAutoIncrement("YES".equalsIgnoreCase(rs.getString("IS_AUTOINCREMENT")))
                        .build();

                columns.add(column);
            }
        }

        // 2. 获取 JDBC 列元数据未提供的 MySQL 列属性。
        String sql = "SELECT COLUMN_NAME, COLUMN_TYPE, EXTRA, GENERATION_EXPRESSION, COLLATION_NAME " +
                     "FROM INFORMATION_SCHEMA.COLUMNS " +
                     "WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ?";

        try (PreparedStatement pstmt = conn.prepareStatement(sql)) {
            pstmt.setString(1, database);
            pstmt.setString(2, table);

            try (ResultSet rs = pstmt.executeQuery()) {
                while (rs.next()) {
                    String columnName = rs.getString("COLUMN_NAME");
                    String declaredType = rs.getString("COLUMN_TYPE");
                    String extra = rs.getString("EXTRA");
                    String genExpr = rs.getString("GENERATION_EXPRESSION");
                    String collation = rs.getString("COLLATION_NAME");

                    // 查找对应的列并设置扩展信息
                    columns.stream()
                            .filter(col -> col.getColumnName().equals(columnName))
                            .findFirst()
                            .ifPresent(col -> {
                                col.setDeclaredType(declaredType);
                                col.setCollationName(collation);
                                // ON UPDATE 表达式
                                if (extra != null && extra.toLowerCase().contains("on update")) {
                                    col.setOnUpdateExpression(extra);
                                }

                                // GENERATED 列
                                if (genExpr != null && !genExpr.isEmpty()) {
                                    col.setGenerationExpression(genExpr);

                                    if (extra != null) {
                                        if (extra.toUpperCase().contains("VIRTUAL GENERATED")) {
                                            col.setGenerationType("VIRTUAL");
                                        } else if (extra.toUpperCase().contains("STORED GENERATED")) {
                                            col.setGenerationType("STORED");
                                        }
                                    }
                                }
                            });
                }
            }
        } catch (SQLException e) {
            log.warn("获取 MySQL 扩展信息失败: {}.{} - {}", database, table, e.getMessage(), e);
        }

        // 3. 获取主键信息（支持复合主键）
        Map<Short, String> orderedPrimaryKey = new TreeMap<>();
        try (ResultSet rs = metaData.getPrimaryKeys(database, null, table)) {
            while (rs.next()) {
                String pkColumn = rs.getString("COLUMN_NAME");
                orderedPrimaryKey.put(rs.getShort("KEY_SEQ"), pkColumn);

                // 标记主键列
                columns.stream()
                        .filter(col -> col.getColumnName().equals(pkColumn))
                        .findFirst()
                        .ifPresent(col -> col.setPrimaryKey(true));
            }
        }

        List<String> pkColumns = List.copyOf(orderedPrimaryKey.values());
        if (!pkColumns.isEmpty()) {
            tableMetadata.setHasPrimaryKey(true);
            tableMetadata.setPrimaryKeyColumns(pkColumns);
            if (pkColumns.size() == 1) {
                tableMetadata.setPrimaryKeyColumn(pkColumns.get(0));
            }
        } else {
            tableMetadata.setHasPrimaryKey(false);
        }

        tableMetadata.setColumns(columns);

        // 4. 获取表注释
        String commentSql = "SELECT TABLE_COMMENT FROM INFORMATION_SCHEMA.TABLES " +
                           "WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ?";
        try (PreparedStatement pstmt = conn.prepareStatement(commentSql)) {
            pstmt.setString(1, database);
            pstmt.setString(2, table);
            try (ResultSet rs = pstmt.executeQuery()) {
                if (rs.next()) {
                    String comment = rs.getString("TABLE_COMMENT");
                    if (comment != null && !comment.isEmpty()) {
                        tableMetadata.setTableComment(comment);
                    }
                }
            }
        } catch (SQLException e) {
            log.warn("获取表注释失败: {}.{}", database, table);
        }

        // 5. 获取索引信息
        Set<String> ignoredIndexes = ignoreFulltextIndexes ? readFulltextIndexNames(conn, database, table) : Set.of();
        Map<String, IndexMetadata> indexMap = new LinkedHashMap<>();
        try (ResultSet rs = metaData.getIndexInfo(database, null, table, false, true)) {
            while (rs.next()) {
                String indexName = rs.getString("INDEX_NAME");

                // 跳过 PRIMARY KEY
                if (indexName == null || "PRIMARY".equalsIgnoreCase(indexName) || ignoredIndexes.contains(indexName)) {
                    continue;
                }

                boolean isUnique = !rs.getBoolean("NON_UNIQUE");
                String columnName = rs.getString("COLUMN_NAME");

                IndexMetadata index = indexMap.computeIfAbsent(indexName, k ->
                    IndexMetadata.builder()
                        .indexName(k)
                        .unique(isUnique)
                        .columns(new ArrayList<>())
                        .build()
                );

                index.getColumns().add(columnName);
            }
        } catch (SQLException e) {
            log.warn("获取索引信息失败: {}.{}", database, table);
        }
        tableMetadata.setIndexes(new ArrayList<>(indexMap.values()));

        return tableMetadata;
    }

    private static Set<String> readFulltextIndexNames(Connection connection, String database, String table)
            throws SQLException {
        Set<String> names = new HashSet<>();
        try (PreparedStatement query = connection.prepareStatement("""
                SELECT TABLE_SCHEMA, TABLE_NAME, INDEX_NAME FROM information_schema.STATISTICS
                WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ? AND INDEX_TYPE = 'FULLTEXT'
                """)) {
            query.setString(1, database);
            query.setString(2, table);
            try (ResultSet rows = query.executeQuery()) {
                while (rows.next()) {
                    if (database.equals(rows.getString(1)) && table.equals(rows.getString(2))) {
                        names.add(rows.getString(3));
                    }
                }
            }
        }
        return names;
    }

    @Override
    public ResultSet queryTableData(Connection conn, TableMetadata table, long offset, int limit) throws SQLException {
        String sql = String.format("SELECT * FROM %s LIMIT %d OFFSET %d",
                quoteIdentifier(table.getSourceDatabase()) + "." + quoteIdentifier(table.getSourceTable()),
                limit, offset);

        Statement stmt = conn.createStatement();
        return stmt.executeQuery(sql);
    }

    @Override
    public ResultSet queryIncrementalDataByPrimaryKey(Connection conn, TableMetadata table,
                                                      Object lastValue, int limit) throws SQLException {
        String sql = String.format("SELECT * FROM %s WHERE %s > ? ORDER BY %s LIMIT ?",
                quoteIdentifier(table.getSourceDatabase()) + "." + quoteIdentifier(table.getSourceTable()),
                quoteIdentifier(table.getPrimaryKeyColumn()),
                quoteIdentifier(table.getPrimaryKeyColumn()));

        PreparedStatement stmt = conn.prepareStatement(sql);
        stmt.setObject(1, lastValue);
        stmt.setInt(2, limit);

        return stmt.executeQuery();
    }

    @Override
    public ResultSet queryTableDataForCheck(Connection conn, TableMetadata table) throws SQLException {
        String sql = String.format("SELECT * FROM %s ORDER BY %s",
                quoteIdentifier(table.getSourceDatabase()) + "." + quoteIdentifier(table.getSourceTable()),
                quoteIdentifier(table.getPrimaryKeyColumn()));

        Statement stmt = conn.createStatement();
        return stmt.executeQuery(sql);
    }

    @Override
    public long getTableRowCount(Connection conn, TableMetadata table) throws SQLException {
        String sql = String.format("SELECT COUNT(*) FROM %s",
                quoteIdentifier(table.getSourceDatabase()) + "." + quoteIdentifier(table.getSourceTable()));

        try (Statement stmt = conn.createStatement();
             ResultSet rs = stmt.executeQuery(sql)) {
            if (rs.next()) {
                return rs.getLong(1);
            }
        }

        return 0;
    }

    @Override
    public long getAverageRowSize(Connection conn, TableMetadata table) throws SQLException {
        String sql = "SELECT AVG_ROW_LENGTH FROM INFORMATION_SCHEMA.TABLES " +
                     "WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ?";

        try (PreparedStatement pstmt = conn.prepareStatement(sql)) {
            pstmt.setString(1, table.getSourceDatabase());
            pstmt.setString(2, table.getSourceTable());

            try (ResultSet rs = pstmt.executeQuery()) {
                if (rs.next()) {
                    return rs.getLong("AVG_ROW_LENGTH");
                }
            }
        }

        return 100; // 默认值
    }

    @Override
    public String quoteIdentifier(String identifier) {
        if (identifier == null || identifier.isEmpty()) {
            throw new IllegalArgumentException("标识符不能为空");
        }
        return "`" + identifier.replace("`", "``") + "`";
    }

    // ========== Phase 1 新增方法：外键依赖和高级查询 ==========

    @Override
    public Map<String, Set<String>> getForeignKeyDependencies(Connection conn, List<TableMetadata> tables) throws SQLException {
        if (tables == null || tables.isEmpty()) {
            return Map.of();
        }

        // 构建表名到元数据的映射
        Map<String, TableMetadata> tableMap = new LinkedHashMap<>();
        for (TableMetadata table : tables) {
            String key = table.getSourceDatabase() + "." + table.getSourceTable();
            tableMap.put(key, table);
        }

        // 构建大小写不敏感的映射（用于匹配 JDBC 返回的可能小写的表名）
        Map<String, List<String>> caseInsensitiveMap = new LinkedHashMap<>();
        for (String key : tableMap.keySet()) {
            String lowerKey = key.toLowerCase();
            caseInsensitiveMap.computeIfAbsent(lowerKey, k -> new ArrayList<>()).add(key);
        }

        Map<String, Set<String>> dependencies = new LinkedHashMap<>();
        DatabaseMetaData metaData = conn.getMetaData();

        for (TableMetadata table : tables) {
            String childKey = table.getSourceDatabase() + "." + table.getSourceTable();
            Set<String> parents = new LinkedHashSet<>();

            try (ResultSet rs = metaData.getImportedKeys(table.getSourceDatabase(), null, table.getSourceTable())) {
                while (rs.next()) {
                    String parentDb = rs.getString("PKTABLE_CAT");
                    String parentTable = rs.getString("PKTABLE_NAME");
                    String parentKey = parentDb + "." + parentTable;

                    // 直接匹配
                    if (tableMap.containsKey(parentKey)) {
                        parents.add(parentKey);
                        continue;
                    }

                    // 大小写不敏感匹配（MySQL Connector/J 可能返回小写）
                    String parentLower = parentKey.toLowerCase();
                    List<String> matches = caseInsensitiveMap.getOrDefault(parentLower, List.of());

                    if (matches.size() > 1) {
                        log.warn("外键引用的父表 {} 匹配多个表: {}，跳过此依赖", parentKey, matches);
                    } else if (matches.size() == 1) {
                        parents.add(matches.get(0));
                    }
                    // size() == 0: 父表不在待同步列表中，忽略（可能是其他数据库的表或已被过滤）
                }
            } catch (SQLException e) {
                log.warn("读取表 {} 的外键失败: {}", childKey, e.getMessage());
            }

            dependencies.put(childKey, parents);
        }

        return dependencies;
    }

    @Override
    public String buildKeysetQuerySql(TableMetadata table, boolean isFirstBatch) {
        List<String> pkColumns = table.getPrimaryKeyColumns();
        if (pkColumns == null || pkColumns.isEmpty()) {
            throw new IllegalArgumentException("表 " + table.getFullSourceName() + " 没有主键，无法使用 keyset 分页");
        }

        String fromClause = quoteIdentifier(table.getSourceDatabase()) + "." + quoteIdentifier(table.getSourceTable());
        String orderBy = pkColumns.stream()
                .map(this::quoteIdentifier)
                .collect(Collectors.joining(", "));

        if (isFirstBatch) {
            // 首批查询：SELECT * FROM table ORDER BY pk LIMIT ?
            return "SELECT * FROM " + fromClause + " ORDER BY " + orderBy + " LIMIT ?";
        } else {
            // 后续批次：SELECT * FROM table WHERE (keyset条件) ORDER BY pk LIMIT ?
            String keysetPredicate = buildKeysetPredicate(pkColumns);
            return "SELECT * FROM " + fromClause + " WHERE " + keysetPredicate + " ORDER BY " + orderBy + " LIMIT ?";
        }
    }

    /**
     * 构建 Keyset 分页的 WHERE 条件
     * 对于复合主键 (a, b, c)，生成：
     * (a > ? OR (a = ? AND b > ?) OR (a = ? AND b = ? AND c > ?))
     *
     * 这种形式避免使用行构造器 (a,b,c) > (?,?,?)，因为部分 MySQL 版本对行构造器用不上索引
     */
    private String buildKeysetPredicate(List<String> pkColumns) {
        List<String> terms = new ArrayList<>();
        for (int i = 0; i < pkColumns.size(); i++) {
            List<String> parts = new ArrayList<>();
            // 前 i 个列相等
            for (int j = 0; j < i; j++) {
                parts.add(quoteIdentifier(pkColumns.get(j)) + " = ?");
            }
            // 第 i 个列大于
            parts.add(quoteIdentifier(pkColumns.get(i)) + " > ?");

            String term = parts.size() == 1 ? parts.get(0) : "(" + String.join(" AND ", parts) + ")";
            terms.add(term);
        }
        return "(" + String.join(" OR ", terms) + ")";
    }

    @Override
    public void bindKeysetParameters(PreparedStatement stmt, Object[] lastKey) throws SQLException {
        if (lastKey == null || lastKey.length == 0) {
            throw new IllegalArgumentException("lastKey 不能为空");
        }

        // 参数绑定顺序：
        // 对于复合主键 (a, b, c)，占位符为：
        // a > ? OR (a = ? AND b > ?) OR (a = ? AND b = ? AND c > ?)
        // 参数顺序为：lastKey[0], lastKey[0], lastKey[1], lastKey[0], lastKey[1], lastKey[2]
        int index = 1;
        for (int i = 0; i < lastKey.length; i++) {
            for (int j = 0; j <= i; j++) {
                stmt.setObject(index++, lastKey[j]);
            }
        }
    }

    @Override
    public String buildStreamingQuerySql(TableMetadata table) {
        return "SELECT * FROM " + quoteIdentifier(table.getSourceDatabase()) +
               "." + quoteIdentifier(table.getSourceTable());
    }

    @Override
    public void configureStreamingStatement(Statement stmt) throws SQLException {
        // MySQL 流式读取配置：
        // 1. TYPE_FORWARD_ONLY + CONCUR_READ_ONLY
        // 2. fetchSize = Integer.MIN_VALUE (触发流式读取)
        // 注意：Statement 的类型在创建时已确定，这里只能设置 fetchSize
        stmt.setFetchSize(Integer.MIN_VALUE);
    }

    @Override
    public boolean supportsKeysetCheck() {
        return true;
    }

    @Override
    public String buildCheckQuerySql(TableMetadata table) {
        List<String> pkColumns = table.getPrimaryKeyColumns();
        if (pkColumns == null || pkColumns.isEmpty()) {
            throw new IllegalArgumentException("表 " + table.getFullSourceName() + " 没有主键，无法进行数据核对");
        }

        String fromClause = quoteIdentifier(table.getSourceDatabase()) + "." + quoteIdentifier(table.getSourceTable());
        String orderBy = pkColumns.stream()
                .map(this::quoteIdentifier)
                .collect(Collectors.joining(", "));

        return "SELECT * FROM " + fromClause + " ORDER BY " + orderBy;
    }

    @Override
    public void configureCheckStatement(Statement stmt) throws SQLException {
        // 与流式读取配置相同
        stmt.setFetchSize(Integer.MIN_VALUE);
    }
}
