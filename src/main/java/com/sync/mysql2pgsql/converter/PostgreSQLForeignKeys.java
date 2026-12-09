package com.sync.mysql2pgsql.converter;

import com.sync.mysql2pgsql.model.ColumnMetadata;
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
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.NavigableMap;
import java.util.Set;
import java.util.TreeMap;
import java.util.stream.Collectors;

final class PostgreSQLForeignKeys {
    private static final String TARGET_TABLES = """
            SELECT n.nspname, c.relname,
                   ARRAY(SELECT a.attname::text FROM pg_catalog.pg_attribute a
                         WHERE a.attrelid = c.oid AND a.attnum > 0 AND NOT a.attisdropped ORDER BY a.attnum)
            FROM pg_catalog.pg_class c
            JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
            WHERE c.relkind IN ('r', 'p') AND lower(n.nspname) = lower(?) AND lower(c.relname) = lower(?)
            """;

    private static final String TARGET_CONSTRAINTS = """
            SELECT c.conname, n.nspname, parent.relname, c.confupdtype, c.confdeltype,
                   ARRAY(SELECT a.attname::text FROM pg_catalog.unnest(c.conkey) WITH ORDINALITY k(num, pos)
                         JOIN pg_catalog.pg_attribute a ON a.attrelid = c.conrelid AND a.attnum = k.num ORDER BY k.pos),
                   ARRAY(SELECT a.attname::text FROM pg_catalog.unnest(c.confkey) WITH ORDINALITY k(num, pos)
                         JOIN pg_catalog.pg_attribute a ON a.attrelid = c.confrelid AND a.attnum = k.num ORDER BY k.pos),
                   c.contype = 'f' AND c.confmatchtype = 's' AND NOT c.condeferrable AND c.convalidated
                   AND coalesce((pg_catalog.to_jsonb(c)->>'conenforced')::boolean, true)
                   AND pg_catalog.to_jsonb(c)->>'confdelsetcols' IS NULL
            FROM pg_catalog.pg_constraint c
            LEFT JOIN pg_catalog.pg_class parent ON parent.oid = c.confrelid
            LEFT JOIN pg_catalog.pg_namespace n ON n.oid = parent.relnamespace
            WHERE c.conrelid = pg_catalog.to_regclass(?)
            """;

    private record Relation(String schema, String table) {
        String qualified() {
            return SqlUtils.quoteIdentifier(schema) + "." + SqlUtils.quoteIdentifier(table);
        }
    }

    private record TargetTable(Relation relation, List<String> columns) {
    }

    private record ColumnPair(String local, String referenced) {
    }

    private record Action(String catalogValue, String sql) {
        static Action fromJdbc(short value) throws SQLException {
            return switch (value) {
                case DatabaseMetaData.importedKeyNoAction -> new Action("a", "NO ACTION");
                case DatabaseMetaData.importedKeyRestrict -> new Action("r", "RESTRICT");
                case DatabaseMetaData.importedKeyCascade -> new Action("c", "CASCADE");
                case DatabaseMetaData.importedKeySetNull -> new Action("n", "SET NULL");
                case DatabaseMetaData.importedKeySetDefault -> new Action("d", "SET DEFAULT");
                default -> throw new SQLException("不支持的外键引用动作 " + value);
            };
        }
    }

    private record SourceKey(Relation referenced, Action update, Action delete, NavigableMap<Integer, ColumnPair> columns) {
        SourceKey(Relation referenced, Action update, Action delete) {
            this(referenced, update, delete, new TreeMap<>());
        }
    }

    private record ForeignKey(Relation referenced, String update, String delete,
                              List<String> localColumns, List<String> referencedColumns) {
    }

    private PostgreSQLForeignKeys() {
    }

    static void apply(Connection source, Connection target, List<TableMetadata> tables) throws SQLException {
        if (target.getAutoCommit()) {
            throw new SQLException("恢复 PostgreSQL 外键需要目标 DDL 事务");
        }

        DatabaseMetaData sourceMetadata = source.getMetaData();
        try (PreparedStatement targetTables = target.prepareStatement(TARGET_TABLES);
             PreparedStatement targetConstraints = target.prepareStatement(TARGET_CONSTRAINTS);
             Statement ddl = target.createStatement()) {
            for (TableMetadata table : tables) {
                restoreTableKeys(sourceMetadata, targetTables, targetConstraints, ddl, tables, table);
            }
        }
    }

    private static void restoreTableKeys(DatabaseMetaData sourceMetadata, PreparedStatement targetTables,
                                         PreparedStatement targetConstraints, Statement ddl, List<TableMetadata> selected,
                                         TableMetadata table) throws SQLException {
        TargetTable child = targetTable(table);
        String qualified = child.relation().qualified();
        try {
            Map<String, SourceKey> sourceKeys = readSourceKeys(sourceMetadata, table);
            if (sourceKeys.isEmpty()) {
                return;
            }
            ddl.execute("LOCK TABLE " + qualified + " IN SHARE ROW EXCLUSIVE MODE");
            Map<String, ForeignKey> existing = readTargetConstraints(targetConstraints, qualified);
            Set<String> requestedNames = sourceKeys.keySet().stream().map(PostgreSQLForeignKeys::targetConstraintName)
                    .collect(Collectors.toSet());
            if (requestedNames.size() != sourceKeys.size()) {
                throw new SQLException("源外键映射到重复的目标约束名");
            }
            for (Map.Entry<String, SourceKey> entry : sourceKeys.entrySet()) {
                try {
                    restoreKey(targetTables, ddl, selected, child, existing, requestedNames, entry.getKey(), entry.getValue());
                } catch (SQLException failure) {
                    throw contextualError("外键 " + entry.getKey(), failure);
                }
            }
        } catch (SQLException failure) {
            throw contextualError("无法恢复 PostgreSQL 外键 " + qualified, failure);
        }
    }

    private static Map<String, SourceKey> readSourceKeys(DatabaseMetaData source, TableMetadata table)
            throws SQLException {
        Map<String, SourceKey> keys = new LinkedHashMap<>();
        try (ResultSet rows = source.getImportedKeys(table.getSourceDatabase(), null, table.getSourceTable())) {
            while (rows.next()) {
                String name = required(rows.getString("FK_NAME"), "外键名");
                String database = rows.getString("PKTABLE_CAT");
                if (database == null) {
                    database = rows.getString("PKTABLE_SCHEM");
                }
                Relation parent = new Relation(required(database, "引用库名"),
                        required(rows.getString("PKTABLE_NAME"), "引用表名"));
                Action update = readAction(rows, "UPDATE_RULE");
                Action delete = readAction(rows, "DELETE_RULE");
                SourceKey key = keys.computeIfAbsent(name, unused -> new SourceKey(parent, update, delete));
                if (!parent.equals(key.referenced()) || !update.equals(key.update()) || !delete.equals(key.delete())) {
                    throw new SQLException("源端返回了不一致的外键定义 " + name);
                }
                ColumnPair pair = new ColumnPair(required(rows.getString("FKCOLUMN_NAME"), "外键列名"),
                        required(rows.getString("PKCOLUMN_NAME"), "引用列名"));
                int position = rows.getInt("KEY_SEQ");
                if (key.columns().putIfAbsent(position, pair) != null) {
                    throw new SQLException("源端返回了重复的外键列位置 " + name);
                }
            }
        }
        return keys;
    }

    private static Map<String, ForeignKey> readTargetConstraints(PreparedStatement query, String qualified)
            throws SQLException {
        query.setString(1, qualified);
        Map<String, ForeignKey> keys = new LinkedHashMap<>();
        try (ResultSet rows = query.executeQuery()) {
            while (rows.next()) {
                String name = rows.getString(1);
                ForeignKey definition = null;
                if (rows.getBoolean(8)) {
                    definition = new ForeignKey(new Relation(rows.getString(2), rows.getString(3)),
                            rows.getString(4), rows.getString(5), columns(rows, 6), columns(rows, 7));
                }
                if (keys.containsKey(name)) {
                    throw new SQLException("目标表存在重复约束名 " + name);
                }
                keys.put(name, definition);
            }
        }
        return keys;
    }

    private static void restoreKey(PreparedStatement targetTables, Statement ddl, List<TableMetadata> selected,
                                   TargetTable child, Map<String, ForeignKey> existing, Set<String> requestedNames,
                                   String sourceName, SourceKey key) throws SQLException {
        TargetTable parent = resolveParent(targetTables, selected, key.referenced());
        List<String> local = new ArrayList<>();
        List<String> referenced = new ArrayList<>();
        int position = 1;
        for (Map.Entry<Integer, ColumnPair> entry : key.columns().entrySet()) {
            if (entry.getKey() != position++) {
                throw new SQLException("源端外键列位置不连续");
            }
            local.add(resolveColumn(child, entry.getValue().local()));
            referenced.add(resolveColumn(parent, entry.getValue().referenced()));
        }

        String name = targetConstraintName(sourceName);
        ForeignKey expected = new ForeignKey(parent.relation(), key.update().catalogValue(), key.delete().catalogValue(),
                local, referenced);
        if (existing.containsKey(name)) {
            if (!expected.equals(existing.get(name))) {
                throw new SQLException("目标约束 " + name + " 已存在且定义不一致");
            }
            return;
        }
        String equivalent = existing.entrySet().stream()
                .filter(entry -> !requestedNames.contains(entry.getKey()) && expected.equals(entry.getValue()))
                .map(Map.Entry::getKey)
                .findFirst().orElse(null);
        if (equivalent != null) {
            existing.remove(equivalent);
            return;
        }
        ddl.execute("ALTER TABLE " + child.relation().qualified() + " ADD CONSTRAINT " + SqlUtils.quoteIdentifier(name)
                + " FOREIGN KEY (" + quoted(local) + ") REFERENCES " + parent.relation().qualified()
                + " (" + quoted(referenced) + ") ON UPDATE " + key.update().sql() + " ON DELETE " + key.delete().sql());
        existing.put(name, expected);
    }

    private static TargetTable resolveParent(PreparedStatement query, List<TableMetadata> selected, Relation parent)
            throws SQLException {
        List<TableMetadata> matches = selected.stream()
                .filter(table -> table.getSourceDatabase().equalsIgnoreCase(parent.schema())
                        && table.getSourceTable().equalsIgnoreCase(parent.table()))
                .sorted((left, right) -> Integer.compare(
                        nameMatch(right.getSourceDatabase(), right.getSourceTable(), parent),
                        nameMatch(left.getSourceDatabase(), left.getSourceTable(), parent)))
                .toList();
        if (!matches.isEmpty()) {
            TableMetadata first = matches.getFirst();
            if (matches.size() > 1) {
                TableMetadata second = matches.get(1);
                if (nameMatch(first.getSourceDatabase(), first.getSourceTable(), parent)
                        == nameMatch(second.getSourceDatabase(), second.getSourceTable(), parent)) {
                    throw new SQLException("引用库表匹配多个源表 " + parent.qualified());
                }
            }
            return targetTable(first);
        }

        query.setString(1, parent.schema());
        query.setString(2, parent.table());
        TargetTable result = null;
        int best = -1;
        boolean ambiguous = false;
        try (ResultSet rows = query.executeQuery()) {
            while (rows.next()) {
                Relation relation = new Relation(rows.getString(1), rows.getString(2));
                int rank = nameMatch(relation.schema(), relation.table(), parent);
                if (rank > best) {
                    result = new TargetTable(relation, columns(rows, 3));
                    best = rank;
                    ambiguous = false;
                } else if (rank == best) {
                    ambiguous = true;
                }
            }
        }
        if (result == null || ambiguous) {
            throw new SQLException("无法唯一定位目标引用表 " + parent.qualified());
        }
        return result;
    }

    private static int nameMatch(String schema, String table, Relation expected) {
        return (schema.equals(expected.schema()) ? 2 : 0) + (table.equals(expected.table()) ? 1 : 0);
    }

    private static TargetTable targetTable(TableMetadata table) {
        return new TargetTable(new Relation(table.getTargetSchema(), table.getTargetTable()),
                table.getColumns().stream().map(ColumnMetadata::getColumnName).toList());
    }

    private static String resolveColumn(TargetTable table, String name) throws SQLException {
        if (table.columns().contains(name)) {
            return name;
        }
        List<String> matches = table.columns().stream().filter(name::equalsIgnoreCase).toList();
        if (matches.size() != 1) {
            throw new SQLException("无法唯一定位外键列 " + table.relation().qualified() + "." + SqlUtils.quoteIdentifier(name));
        }
        return matches.getFirst();
    }

    private static List<String> columns(ResultSet rows, int index) throws SQLException {
        var array = rows.getArray(index);
        try {
            return List.of((String[]) array.getArray());
        } finally {
            array.free();
        }
    }

    private static String quoted(List<String> columns) {
        return columns.stream().map(SqlUtils::quoteIdentifier).collect(Collectors.joining(", "));
    }

    private static String targetConstraintName(String name) {
        byte[] bytes = name.getBytes(StandardCharsets.UTF_8);
        return bytes.length <= 63 ? name : "fk_" + DigestUtils.md5DigestAsHex(bytes);
    }

    private static String required(String value, String label) throws SQLException {
        if (value == null || value.isEmpty()) {
            throw new SQLException("源端未返回" + label);
        }
        return value;
    }

    private static Action readAction(ResultSet rows, String column) throws SQLException {
        short value = rows.getShort(column);
        if (rows.wasNull()) {
            throw new SQLException("源端未返回外键引用动作 " + column);
        }
        return Action.fromJdbc(value);
    }

    private static SQLException contextualError(String context, SQLException failure) {
        return new SQLException(context + "，" + failure.getMessage(), failure.getSQLState(), failure);
    }
}
