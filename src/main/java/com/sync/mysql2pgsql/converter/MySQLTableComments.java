package com.sync.mysql2pgsql.converter;

import com.sync.mysql2pgsql.model.ColumnMetadata;
import com.sync.mysql2pgsql.model.TableMetadata;
import com.sync.mysql2pgsql.util.SqlUtils;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

final class MySQLTableComments {

    private record IndexComment(String name, String text) {
    }

    private MySQLTableComments() {
    }

    static void apply(Connection source, Connection target, List<TableMetadata> tables, boolean ignoreFulltextIndexes)
            throws SQLException {
        Map<String, Map<String, List<IndexComment>>> commentCache = new HashMap<>();
        try (PreparedStatement readIndexComments = source.prepareStatement("""
                SELECT DISTINCT TABLE_NAME, INDEX_NAME, INDEX_COMMENT
                FROM information_schema.statistics
                WHERE TABLE_SCHEMA = ? AND INDEX_COMMENT <> '' AND (? OR INDEX_TYPE <> 'FULLTEXT')
                """);
             PreparedStatement writeLiteral = target.prepareStatement("SELECT pg_catalog.quote_literal(?)");
             Statement ddl = target.createStatement()) {
            readIndexComments.setBoolean(2, !ignoreFulltextIndexes);
            for (TableMetadata table : tables) {
                Map<String, List<IndexComment>> comments = commentCache.get(table.getSourceDatabase());
                if (comments == null) {
                    comments = readIndexComments(readIndexComments, table.getSourceDatabase());
                    commentCache.put(table.getSourceDatabase(), comments);
                }
                String schema = SqlUtils.quoteIdentifier(table.getTargetSchema());
                String name = schema + "." + SqlUtils.quoteIdentifier(table.getTargetTable());
                writeComment(ddl, writeLiteral, "TABLE " + name, table.getTableComment());
                for (ColumnMetadata column : table.getColumns()) {
                    writeComment(ddl, writeLiteral, "COLUMN " + name + "." + SqlUtils.quoteIdentifier(column.getColumnName()),
                            column.getComment());
                }
                List<IndexComment> indexes = comments.get(table.getSourceTable());
                if (indexes != null) {
                    applyIndexComments(target, ddl, writeLiteral, table, schema, indexes);
                }
            }
        }
    }

    private static Map<String, List<IndexComment>> readIndexComments(PreparedStatement query, String database)
            throws SQLException {
        Map<String, List<IndexComment>> byTable = new HashMap<>();
        query.setString(1, database);
        try (ResultSet result = query.executeQuery()) {
            while (result.next()) {
                byTable.computeIfAbsent(result.getString("TABLE_NAME"), unused -> new ArrayList<>())
                        .add(new IndexComment(result.getString("INDEX_NAME"), result.getString("INDEX_COMMENT")));
            }
        }
        return byTable;
    }

    private static void applyIndexComments(Connection target, Statement ddl, PreparedStatement literal, TableMetadata table,
                                           String schema, List<IndexComment> comments) throws SQLException {
        Set<String> indexNames = new LinkedHashSet<>();
        try (ResultSet result = target.getMetaData().getIndexInfo(null, table.getTargetSchema(), table.getTargetTable(), false, false)) {
            while (result.next()) {
                String name = result.getString("INDEX_NAME");
                if (name != null) {
                    indexNames.add(name);
                }
            }
        }
        for (IndexComment comment : comments) {
            String name = comment.name();
            String restored = MySQLSchemaSupport.restoredIndexName(table, name);
            if (indexNames.contains(restored)) {
                name = restored;
            }
            if (!indexNames.contains(name)) {
                // KDTS suffixes index names so identically named indexes on different tables can coexist.
                List<String> renamed = indexNames.stream()
                        .filter(index -> index.startsWith(comment.name() + "_")
                                && index.substring(comment.name().length() + 1).matches("[0-9A-Fa-f]{1,8}"))
                        .toList();
                if (renamed.size() != 1) {
                    throw new SQLException("无法定位目标索引以保留注释 " + table.getFullTargetName() + "." + name);
                }
                name = renamed.getFirst();
            }
            writeComment(ddl, literal, "INDEX " + schema + "." + SqlUtils.quoteIdentifier(name), comment.text());
        }
    }

    private static void writeComment(Statement ddl, PreparedStatement literal, String object, String comment)
            throws SQLException {
        if (comment == null || comment.isEmpty()) {
            return;
        }
        literal.setString(1, comment);
        try (ResultSet quoted = literal.executeQuery()) {
            if (!quoted.next()) {
                throw new SQLException("无法转义目标对象注释 " + object);
            }
            ddl.execute("COMMENT ON " + object + " IS " + quoted.getString(1));
        }
    }
}
