package com.sync.mysql2pgsql.converter;

import com.sync.mysql2pgsql.model.ColumnMetadata;
import com.sync.mysql2pgsql.model.TableMetadata;
import com.sync.mysql2pgsql.util.SqlUtils;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.StringJoiner;
import java.util.stream.Collectors;

/** Preserves MySQL character capacity on Kingbase databases that count UTF-8 text by byte. */
final class KingbaseTextCapacity {
    private static final int MAX_UTF8_BYTES_PER_CHARACTER = 4;
    private static final int VARLENA_HEADER_SIZE = 4;

    private static final String TEXT_COLUMNS = """
            SELECT r.relname, a.attname, t.typname, a.atttypmod, cn.nspname, co.collname
            FROM pg_catalog.pg_namespace ns
            JOIN pg_catalog.pg_class r ON r.relnamespace = ns.oid
            JOIN pg_catalog.pg_attribute a ON a.attrelid = r.oid
            JOIN pg_catalog.pg_type t ON t.oid = a.atttypid
            LEFT JOIN pg_catalog.pg_collation co ON co.oid = a.attcollation AND a.attcollation <> t.typcollation
            LEFT JOIN pg_catalog.pg_namespace cn ON cn.oid = co.collnamespace
            WHERE ns.nspname = ? AND r.relkind IN ('r', 'p') AND a.attnum > 0 AND NOT a.attisdropped
              AND t.typname IN ('varchar', 'varcharbyte', 'bpchar', 'bpcharbyte')
            """;

    private record TextColumn(String table, String column) {
    }

    private record TargetType(String name, int typeModifier, String collationSchema, String collation) {
        boolean isFixedWidth() {
            return name.startsWith("bpchar");
        }

        int capacity() {
            return typeModifier < 0 ? -1 : typeModifier - VARLENA_HEADER_SIZE;
        }

        String widenedType(int minimum) {
            if (capacity() < 0) {
                return "VARCHAR";
            }
            return "VARCHAR(" + Math.max(capacity(), minimum) + (name.endsWith("byte") ? " BYTE)" : ")");
        }

        String collationClause() {
            if (collation == null) {
                return "";
            }
            return " COLLATE " + SqlUtils.quoteIdentifier(collationSchema) + "." + SqlUtils.quoteIdentifier(collation);
        }
    }

    private KingbaseTextCapacity() {
    }

    static void apply(Connection target, List<TableMetadata> tables) throws SQLException {
        if (tables.isEmpty()) {
            return;
        }
        try (Statement ddl = target.createStatement()) {
            try (ResultSet encoding = ddl.executeQuery("SHOW server_encoding")) {
                if (!encoding.next() || !"SQL_ASCII".equalsIgnoreCase(encoding.getString(1))) {
                    return;
                }
            }
            if (target.getAutoCommit()) {
                throw new SQLException("扩容 SQL_ASCII 文本列需要目标 DDL 事务");
            }

            Map<String, List<TableMetadata>> bySchema = tables.stream()
                    .collect(Collectors.groupingBy(TableMetadata::getTargetSchema));
            try (PreparedStatement query = target.prepareStatement(TEXT_COLUMNS)) {
                for (var schema : bySchema.entrySet()) {
                    Map<TextColumn, TargetType> targetTypes = readTargetTypes(query, schema.getKey());
                    for (TableMetadata table : schema.getValue()) {
                        widenTable(ddl, table, targetTypes);
                    }
                }
            }
        }
    }

    private static Map<TextColumn, TargetType> readTargetTypes(PreparedStatement query, String schema) throws SQLException {
        Map<TextColumn, TargetType> types = new HashMap<>();
        query.setString(1, schema);
        try (ResultSet columns = query.executeQuery()) {
            while (columns.next()) {
                var name = new TextColumn(columns.getString(1), columns.getString(2));
                var type = new TargetType(columns.getString(3), columns.getInt(4), columns.getString(5), columns.getString(6));
                types.put(name, type);
            }
        }
        return types;
    }

    private static void widenTable(Statement ddl, TableMetadata table, Map<TextColumn, TargetType> targetTypes)
            throws SQLException {
        StringJoiner changes = new StringJoiner(", ");
        for (ColumnMetadata column : table.getColumns()) {
            Integer characters = column.getColumnSize();
            if ((!"CHAR".equalsIgnoreCase(column.getDataType()) && !"VARCHAR".equalsIgnoreCase(column.getDataType()))
                    || characters == null || characters <= 0) {
                continue;
            }
            TargetType existing = targetTypes.get(new TextColumn(table.getTargetTable(), column.getColumnName()));
            if (existing == null || (existing.capacity() < 0 && !existing.isFixedWidth())) {
                continue;
            }
            if (characters > Integer.MAX_VALUE / MAX_UTF8_BYTES_PER_CHARACTER) {
                throw new SQLException("SQL_ASCII 文本列容量超出范围: " + table.getFullTargetName() + "."
                        + column.getColumnName());
            }
            int capacity = characters * MAX_UTF8_BYTES_PER_CHARACTER;
            if (existing.isFixedWidth() || existing.capacity() < capacity) {
                changes.add("ALTER COLUMN " + SqlUtils.quoteIdentifier(column.getColumnName()) + " TYPE "
                        + existing.widenedType(capacity) + existing.collationClause());
            }
        }
        if (changes.length() != 0) {
            ddl.execute("ALTER TABLE " + SqlUtils.quoteIdentifier(table.getTargetSchema()) + "."
                    + SqlUtils.quoteIdentifier(table.getTargetTable()) + " " + changes);
        }
    }
}
