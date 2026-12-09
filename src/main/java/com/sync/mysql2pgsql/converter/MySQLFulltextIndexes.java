package com.sync.mysql2pgsql.converter;

import com.sync.mysql2pgsql.model.IndexMetadata;
import com.sync.mysql2pgsql.model.TableMetadata;
import com.sync.mysql2pgsql.util.SqlUtils;

import java.sql.Array;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

/** Restores MySQL FULLTEXT indexes using PostgreSQL-compatible text-search GIN indexes. */
final class MySQLFulltextIndexes {
    private static final String SOURCE_FULLTEXT = """
            SELECT TABLE_NAME, INDEX_NAME, COLUMN_NAME, SEQ_IN_INDEX, NON_UNIQUE
            FROM information_schema.STATISTICS
            WHERE TABLE_SCHEMA = ? AND INDEX_TYPE = 'FULLTEXT'
            ORDER BY TABLE_NAME, INDEX_NAME, SEQ_IN_INDEX
            """;

    private static final String TARGET_INDEXES = """
            SELECT ic.relname, m.amname, p.indisvalid AND p.indisready,
                   NOT p.indisunique AND NOT p.indisexclusion AND p.indpred IS NULL
                       AND p.indnatts = p.indnkeyatts AND NOT EXISTS (
                           SELECT 1 FROM pg_catalog.pg_constraint c WHERE c.conindid = ic.oid
                       ),
                   ARRAY(SELECT a.attname::text
                         FROM unnest(p.indkey) WITH ORDINALITY AS k(attnum, position_no)
                         LEFT JOIN pg_catalog.pg_attribute a ON a.attrelid = p.indrelid AND a.attnum = k.attnum
                         ORDER BY k.position_no),
                   CASE WHEN p.indexprs IS NOT NULL AND p.indnkeyatts = 1
                        THEN pg_catalog.pg_get_indexdef(ic.oid, 1, true) END,
                   ARRAY(SELECT DISTINCT a.attname::text
                         FROM pg_catalog.pg_depend d JOIN pg_catalog.pg_attribute a
                           ON a.attrelid = d.refobjid AND a.attnum = d.refobjsubid
                         WHERE d.classid = 'pg_catalog.pg_class'::regclass AND d.objid = ic.oid
                           AND d.refclassid = 'pg_catalog.pg_class'::regclass AND d.refobjid = p.indrelid)
            FROM pg_catalog.pg_index p
            JOIN pg_catalog.pg_class ic ON ic.oid = p.indexrelid
            JOIN pg_catalog.pg_am m ON m.oid = ic.relam
            WHERE p.indrelid = pg_catalog.to_regclass(?)
            """;

    private record SourceIndex(String table, String name) {
    }

    private record TargetIndex(String name, String method, boolean valid, boolean standalone, List<String> keys,
                               String expression, Set<String> referencedColumns) {
    }

    private MySQLFulltextIndexes() {
    }

    static void apply(Connection source, Connection target, List<TableMetadata> tables) throws SQLException {
        if (tables.isEmpty()) {
            return;
        }
        if (target.getAutoCommit()) {
            throw new SQLException("恢复 FULLTEXT 索引需要目标 DDL 事务");
        }
        Map<String, List<TableMetadata>> bySchema = tables.stream()
                .collect(Collectors.groupingBy(TableMetadata::getSourceDatabase));
        try (PreparedStatement sourceQuery = source.prepareStatement(SOURCE_FULLTEXT);
             PreparedStatement targetQuery = target.prepareStatement(TARGET_INDEXES);
             Statement ddl = target.createStatement()) {
            for (var schema : bySchema.entrySet()) {
                Map<String, TableMetadata> selected = new HashMap<>();
                for (TableMetadata table : schema.getValue()) {
                    selected.put(table.getSourceTable(), table);
                }
                Map<SourceIndex, List<String>> sourceIndexes = readFulltext(sourceQuery, schema.getKey(), selected.keySet());
                for (var index : sourceIndexes.entrySet()) {
                    SourceIndex identity = index.getKey();
                    TableMetadata table = selected.get(identity.table());
                    IndexMetadata metadata = table.getIndexes().stream()
                            .filter(candidate -> candidate.getIndexName().equals(identity.name()))
                            .findFirst().orElseThrow(() -> new SQLException(
                                    "缺少源 FULLTEXT 索引元数据: " + table.getFullSourceName() + "." + identity.name()));
                    List<String> columns = index.getValue();
                    if (metadata.isUnique() || !metadata.getColumns().equals(columns)) {
                        throw new SQLException("源 FULLTEXT 索引与已读取的元数据不一致: " + table.getFullSourceName()
                                + "." + identity.name());
                    }
                    replaceIndex(ddl, targetQuery, table, identity.name(), columns);
                    metadata.setIndexType("FULLTEXT");
                }
            }
        }
    }

    private static Map<SourceIndex, List<String>> readFulltext(PreparedStatement query, String schema,
                                                                Set<String> selected) throws SQLException {
        Map<SourceIndex, List<String>> indexes = new LinkedHashMap<>();
        query.setString(1, schema);
        try (ResultSet rows = query.executeQuery()) {
            while (rows.next()) {
                String table = rows.getString(1);
                if (!selected.contains(table)) {
                    continue;
                }
                var key = new SourceIndex(table, rows.getString(2));
                List<String> columns = indexes.computeIfAbsent(key, unused -> new ArrayList<>());
                String column = rows.getString(3);
                if (column == null || rows.getInt(4) != columns.size() + 1 || !rows.getBoolean(5)) {
                    throw new SQLException("不支持的源 FULLTEXT 索引结构: " + schema + "." + table + "." + key.name());
                }
                columns.add(column);
            }
        }
        return indexes;
    }

    private static void replaceIndex(Statement ddl, PreparedStatement query, TableMetadata table, String sourceName,
                                     List<String> columns) throws SQLException {
        String schema = SqlUtils.quoteIdentifier(table.getTargetSchema());
        String tableName = schema + "." + SqlUtils.quoteIdentifier(table.getTargetTable());
        String restored = MySQLSchemaSupport.restoredIndexName(table, sourceName);
        Set<String> otherNames = table.getIndexes().stream().map(IndexMetadata::getIndexName)
                .filter(name -> !name.equals(sourceName)).collect(Collectors.toSet());
        ddl.execute("LOCK TABLE " + tableName + " IN ACCESS EXCLUSIVE MODE");
        List<TargetIndex> indexes = readTargetIndexes(query, tableName);
        boolean present = false;
        for (TargetIndex index : indexes) {
            if (index.name().equals(restored) && isFulltextIndex(index, columns)) {
                present = true;
                continue;
            }
            boolean legacyName = index.name().equals(sourceName) || index.name().equals(restored)
                    || isKdtsName(index.name(), sourceName);
            if (legacyName && !otherNames.contains(index.name()) && "btree".equals(index.method())
                    && index.standalone() && index.expression() == null && index.keys().equals(columns)) {
                ddl.execute("DROP INDEX " + schema + "." + SqlUtils.quoteIdentifier(index.name()));
            } else if (index.name().equals(restored)) {
                throw new SQLException("FULLTEXT 目标索引名已被其他索引占用: " + table.getFullTargetName() + "." + restored);
            }
        }
        if (!present) {
            ddl.execute("CREATE INDEX " + SqlUtils.quoteIdentifier(restored) + " ON " + tableName
                    + " USING gin (" + searchExpression(columns) + ")");
        }
    }

    private static List<TargetIndex> readTargetIndexes(PreparedStatement query, String tableName) throws SQLException {
        query.setString(1, tableName);
        try (ResultSet rows = query.executeQuery()) {
            List<TargetIndex> indexes = new ArrayList<>();
            while (rows.next()) {
                indexes.add(new TargetIndex(rows.getString(1), rows.getString(2), rows.getBoolean(3), rows.getBoolean(4),
                        readStrings(rows.getArray(5)), rows.getString(6), new HashSet<>(readStrings(rows.getArray(7)))));
            }
            return indexes;
        }
    }

    private static List<String> readStrings(Array values) throws SQLException {
        try {
            return Arrays.asList((String[]) values.getArray());
        } finally {
            values.free();
        }
    }

    private static boolean isKdtsName(String name, String sourceName) {
        String prefix = sourceName + "_";
        return name.startsWith(prefix) && name.substring(prefix.length()).matches("[0-9A-Fa-f]{1,8}");
    }

    private static boolean isFulltextIndex(TargetIndex index, List<String> columns) {
        String expression = index.expression();
        return "gin".equals(index.method()) && index.valid() && index.standalone() && expression != null
                && expression.contains("to_tsvector(") && expression.contains("'simple'::regconfig")
                && index.referencedColumns().equals(Set.copyOf(columns));
    }

    private static String searchExpression(List<String> columns) {
        String text = textValue(columns.getFirst());
        for (String column : columns.subList(1, columns.size())) {
            text = "pg_catalog.textcat(pg_catalog.textcat(" + text + ", ' '::text), " + textValue(column) + ")";
        }
        return "pg_catalog.to_tsvector('pg_catalog.simple'::pg_catalog.regconfig, " + text + ")";
    }

    private static String textValue(String column) {
        return "coalesce(" + SqlUtils.quoteIdentifier(column) + "::text, ''::text)";
    }
}
