package com.sync.mysql2pgsql.converter;

import com.sync.mysql2pgsql.dialect.KingbaseTargetDatabase;
import com.sync.mysql2pgsql.model.ColumnMetadata;
import com.sync.mysql2pgsql.model.TableMetadata;
import com.sync.mysql2pgsql.util.SqlUtils;
import lombok.extern.slf4j.Slf4j;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.StringJoiner;
import java.util.TreeMap;
import java.util.TreeSet;

/** 严格模式下恢复 _bin 列的二进制比较，所有模式都报告排序规则差异。 */
@Slf4j
final class KingbaseColumnCollations {
    private static final int MAX_EXAMPLES = 5;
    private static final String UTF8_BIN = "utf8_bin";
    private static final Set<String> MYSQL_TEXT_TYPES =
            Set.of("CHAR", "VARCHAR", "TINYTEXT", "TEXT", "MEDIUMTEXT", "LONGTEXT", "ENUM", "SET");
    private static final String TABLE_COLLATIONS = """
            SELECT a.attname, pg_catalog.format_type(a.atttypid, a.atttypmod), c.collname,
                   c.collname = 'utf8_bin' AND c.collnamespace = 'pg_catalog'::pg_catalog.regnamespace
            FROM pg_catalog.pg_attribute a
            LEFT JOIN pg_catalog.pg_collation c ON c.oid = a.attcollation
            WHERE a.attrelid = pg_catalog.to_regclass(?) AND a.attnum > 0 AND NOT a.attisdropped
            """;
    // 旧版 pg_database 没有 daticulocale，通过 JSON 读取可选字段，避免引用不存在的列。
    private static final String TARGET_COLUMNS = """
            SELECT n.nspname, r.relname, a.attname, c.collname,
                   (SELECT COALESCE(NULLIF(pg_catalog.to_jsonb(d)->>'daticulocale', ''),
                                    NULLIF(d.datcollate, ''), current_setting('lc_collate'))
                    FROM pg_catalog.pg_database d WHERE d.datname = pg_catalog.current_database())
            FROM pg_catalog.pg_attribute a
            JOIN pg_catalog.pg_class r ON r.oid = a.attrelid
            JOIN pg_catalog.pg_namespace n ON n.oid = r.relnamespace
            LEFT JOIN pg_catalog.pg_collation c ON c.oid = a.attcollation
            WHERE n.nspname IN (%s) AND r.relkind IN ('r', 'p') AND a.attnum > 0 AND NOT a.attisdropped
            ORDER BY n.nspname, r.relname, a.attnum
            """;

    private record ColumnRef(String schema, String table, String column) {
    }

    private record TargetColumn(String sqlType, String collation, boolean binary) {
    }

    private KingbaseColumnCollations() {
    }

    static void applyBinaryColumns(Connection target, List<TableMetadata> tables) throws SQLException {
        if (target.getAutoCommit()) {
            throw new SQLException("恢复金仓二进制排序规则需要目标 DDL 事务");
        }
        KingbaseTargetDatabase.verify(target);
        inspectBinaryColumns(target, tables, true);
    }

    static void verifyBinaryColumns(Connection target, List<TableMetadata> tables) throws SQLException {
        inspectBinaryColumns(target, tables, false);
    }

    private static void inspectBinaryColumns(Connection target, List<TableMetadata> tables, boolean apply) throws SQLException {
        try (PreparedStatement query = target.prepareStatement(TABLE_COLLATIONS)) {
            for (TableMetadata table : tables) {
                List<String> binary = binaryColumns(table);
                if (binary.isEmpty()) {
                    continue;
                }
                String tableName = SqlUtils.quoteIdentifier(table.getTargetSchema()) + "."
                        + SqlUtils.quoteIdentifier(table.getTargetTable());
                Map<String, TargetColumn> columns = readTableCollations(query, tableName);
                List<String> remaining = mismatchedBinaryColumns(tableName, binary, columns);
                if (remaining.isEmpty()) {
                    continue;
                }
                if (!apply) {
                    throw binaryMismatch(tableName, remaining);
                }
                try (Statement ddl = target.createStatement()) {
                    ddl.execute("LOCK TABLE " + tableName + " IN ACCESS EXCLUSIVE MODE");
                    columns = readTableCollations(query, tableName);
                    remaining = mismatchedBinaryColumns(tableName, binary, columns);
                    StringJoiner changes = new StringJoiner(", ");
                    for (String column : remaining) {
                        changes.add("ALTER COLUMN " + SqlUtils.quoteIdentifier(column) + " TYPE "
                                + columns.get(column).sqlType() + " COLLATE pg_catalog." + UTF8_BIN);
                    }
                    if (!remaining.isEmpty()) {
                        ddl.execute("ALTER TABLE " + tableName + " " + changes);
                        remaining = mismatchedBinaryColumns(tableName, binary, readTableCollations(query, tableName));
                        if (!remaining.isEmpty()) {
                            throw binaryMismatch(tableName, remaining);
                        }
                    }
                }
            }
        }
    }

    private static List<String> binaryColumns(TableMetadata table) throws SQLException {
        List<String> binary = new ArrayList<>();
        for (ColumnMetadata column : table.getColumns()) {
            String rule = column.getCollationName();
            if (rule == null || rule.isBlank()) {
                // 读取扩展元数据失败时不能把未知的文本列直接当成不区分大小写。
                if (column.getDataType() != null && MYSQL_TEXT_TYPES.contains(column.getDataType().toUpperCase(Locale.ROOT))) {
                    throw new SQLException("无法确认 MySQL 文本列的排序规则 "
                            + table.getFullSourceName() + "." + column.getColumnName());
                }
            } else if (rule.toLowerCase(Locale.ROOT).endsWith("_bin")) {
                binary.add(column.getColumnName());
            }
        }
        return binary;
    }

    private static List<String> mismatchedBinaryColumns(String table, List<String> binary,
                                                         Map<String, TargetColumn> columns) throws SQLException {
        List<String> remaining = new ArrayList<>();
        for (String name : binary) {
            TargetColumn column = columns.get(name);
            if (column == null || column.collation() == null) {
                throw new SQLException("金仓目标列无法保留源端二进制排序规则 " + table + "." + name);
            }
            if (!column.binary()) {
                remaining.add(name);
            }
        }
        return remaining;
    }

    private static SQLException binaryMismatch(String table, List<String> columns) {
        return new SQLException("金仓目标列须使用 " + UTF8_BIN + " 以保留源端二进制比较 " + table + " " + columns);
    }

    private static Map<String, TargetColumn> readTableCollations(PreparedStatement query, String table) throws SQLException {
        Map<String, TargetColumn> columns = new HashMap<>();
        query.setString(1, table);
        try (ResultSet result = query.executeQuery()) {
            while (result.next()) {
                columns.put(result.getString(1), new TargetColumn(result.getString(2), result.getString(3), result.getBoolean(4)));
            }
        }
        return columns;
    }

    static void warnDifferences(Connection target, List<TableMetadata> tables) throws SQLException {
        Map<ColumnRef, String> sourceRules = new HashMap<>();
        Set<String> schemas = new TreeSet<>();
        for (TableMetadata table : tables) {
            for (ColumnMetadata column : table.getColumns()) {
                if (column.getCollationName() != null) {
                    schemas.add(table.getTargetSchema());
                    sourceRules.put(new ColumnRef(table.getTargetSchema(), table.getTargetTable(),
                            column.getColumnName()), column.getCollationName());
                }
            }
        }
        if (sourceRules.isEmpty()) {
            return;
        }

        Map<String, Integer> counts = new TreeMap<>();
        List<String> examples = new ArrayList<>();
        int mismatches = 0;
        String placeholders = String.join(", ", Collections.nCopies(schemas.size(), "?"));
        try (PreparedStatement statement = target.prepareStatement(TARGET_COLUMNS.formatted(placeholders))) {
            int parameter = 1;
            for (String schema : schemas) {
                statement.setString(parameter++, schema);
            }
            try (ResultSet columns = statement.executeQuery()) {
                while (columns.next()) {
                    var ref = new ColumnRef(columns.getString(1), columns.getString(2), columns.getString(3));
                    String sourceRule = sourceRules.get(ref);
                    if (sourceRule == null) {
                        continue;
                    }
                    String targetRule = columns.getString(4);
                    boolean inherited = "default".equals(targetRule);
                    String effectiveRule = inherited ? columns.getString(5) : targetRule;
                    if (sourceRule.equalsIgnoreCase(effectiveRule)) {
                        continue;
                    }
                    if (inherited) {
                        targetRule = "default (" + effectiveRule + ")";
                    }
                    String mapping = sourceRule + " → " + (targetRule == null ? "无列排序规则" : targetRule);
                    counts.merge(mapping, 1, Integer::sum);
                    mismatches++;
                    String column = ref.schema() + "." + ref.table() + "." + ref.column();
                    log.debug("MySQL → 金仓排序规则差异 {} [{}]", column, mapping);
                    if (examples.size() < MAX_EXAMPLES) {
                        examples.add(column);
                    }
                }
            }
        }
        if (mismatches > 0) {
            log.warn("MySQL → 金仓有 {} 列的排序规则与源端不同，需核查等值比较、LIKE、排序及唯一约束。"
                    + " 规则分布 {}，示例列 {}。完整列清单见 DEBUG 日志。", mismatches, counts, examples);
        }
    }
}
