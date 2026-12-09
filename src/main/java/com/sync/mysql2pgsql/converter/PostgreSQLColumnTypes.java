package com.sync.mysql2pgsql.converter;

import com.sync.mysql2pgsql.model.ColumnMetadata;
import com.sync.mysql2pgsql.model.TableMetadata;

import java.sql.Array;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;

/** Validates the types accepted by the PostgreSQL KDTS data path. */
final class PostgreSQLColumnTypes {

    private PostgreSQLColumnTypes() {
    }

    static void verify(Connection target, List<TableMetadata> tables) throws SQLException {
        if (tables.isEmpty()) {
            return;
        }

        Map<ColumnName, TargetType> types = new HashMap<>();
        String[] schemas = tables.stream().map(TableMetadata::getTargetSchema).distinct().toArray(String[]::new);
        Array filter = target.createArrayOf("text", schemas);
        try (var query = target.prepareStatement("""
                SELECT table_schema, table_name, column_name, udt_name, character_maximum_length,
                       numeric_precision, numeric_scale, datetime_precision
                FROM information_schema.columns
                WHERE table_schema::text = ANY (?)
                """)) {
            query.setArray(1, filter);
            try (var rows = query.executeQuery()) {
                while (rows.next()) {
                    types.put(new ColumnName(rows.getString(1), rows.getString(2), rows.getString(3)),
                            new TargetType(rows.getString(4), rows.getObject(5, Integer.class),
                                    rows.getObject(6, Integer.class), rows.getObject(7, Integer.class),
                                    rows.getObject(8, Integer.class)));
                }
            }
        } finally {
            filter.free();
        }

        for (TableMetadata table : tables) {
            for (ColumnMetadata column : table.getColumns()) {
                TargetType type = types.get(new ColumnName(table.getTargetSchema(), table.getTargetTable(),
                        column.getColumnName()));
                if (type == null || !isCompatible(column, type)) {
                    throw new SQLException("PostgreSQL 目标列类型与 MySQL 源定义不兼容 "
                            + table.getFullTargetName() + "." + column.getColumnName()
                            + "，源类型 " + column.getDataType()
                            + "，目标类型 " + (type == null ? "缺失" : type));
                }
            }
        }
    }

    private static boolean isCompatible(ColumnMetadata source, TargetType target) {
        String sourceType = source.getDataType().toUpperCase(Locale.ROOT);
        int integerBits = switch (sourceType) {
            case "TINYINT" -> 8;
            case "TINYINT UNSIGNED" -> 9;
            case "SMALLINT" -> 16;
            case "SMALLINT UNSIGNED" -> 17;
            case "MEDIUMINT" -> 24;
            case "MEDIUMINT UNSIGNED" -> 25;
            case "INT", "INTEGER" -> 32;
            case "INT UNSIGNED", "INTEGER UNSIGNED" -> 33;
            case "BIGINT" -> 64;
            // KDTS uses bigserial for AUTO_INCREMENT and numeric for other unsigned bigint columns.
            case "BIGINT UNSIGNED" -> source.isAutoIncrement() ? 64 : 65;
            default -> 0;
        };
        if (integerBits > 0) {
            return target.supportsInteger(integerBits);
        }
        return switch (sourceType) {
            case "DECIMAL", "DECIMAL UNSIGNED", "NUMERIC", "NUMERIC UNSIGNED" -> "numeric".equals(target.name)
                    && target.supportsNumeric(source.getColumnSize(), source.getDecimalDigits());
            case "FLOAT", "FLOAT UNSIGNED" -> "float4".equals(target.name) || "float8".equals(target.name);
            case "DOUBLE", "DOUBLE UNSIGNED", "REAL", "REAL UNSIGNED" -> "float8".equals(target.name);
            case "CHAR", "VARCHAR", "TINYTEXT", "TEXT", "MEDIUMTEXT", "LONGTEXT" ->
                    target.supportsText(source.getColumnSize());
            case "ENUM", "SET" -> target.supportsText(null);
            case "BINARY", "VARBINARY", "TINYBLOB", "BLOB", "MEDIUMBLOB", "LONGBLOB" ->
                    "bytea".equals(target.name);
            case "TIMESTAMP", "DATETIME" -> "timestamp".equals(target.name)
                    && target.supportsTime(source.getDecimalDigits());
            case "DATE" -> "date".equals(target.name);
            case "TIME" -> "time".equals(target.name) && target.supportsTime(source.getDecimalDigits());
            case "YEAR" -> target.supportsInteger(16);
            case "BIT" -> "bit".equals(target.name) && target.length != null && target.length.equals(source.getColumnSize());
            case "JSON" -> "json".equals(target.name);
            // Check the families handled by the synchronizer and leave other KDTS mappings to the vendor.
            default -> true;
        };
    }

    private record ColumnName(String schema, String table, String column) {
    }

    private record TargetType(String name, Integer length, Integer precision, Integer scale, Integer timePrecision) {

        private boolean supportsInteger(int bits) {
            return switch (name) {
                case "int2" -> bits <= 16;
                case "int4" -> bits <= 32;
                case "int8" -> bits <= 64;
                case "numeric" -> supportsNumeric((int) Math.ceil((bits - 1) * Math.log10(2)), 0);
                default -> false;
            };
        }

        private boolean supportsNumeric(Integer sourcePrecision, Integer sourceScale) {
            return precision == null || sourcePrecision == null || sourceScale == null
                    || (scale != null && scale >= sourceScale && precision - scale >= sourcePrecision - sourceScale);
        }

        private boolean supportsText(Integer sourceLength) {
            return switch (name) {
                case "text", "varchar", "bpchar" -> length == null || sourceLength == null || length >= sourceLength;
                default -> false;
            };
        }

        private boolean supportsTime(Integer sourcePrecision) {
            return sourcePrecision == null || timePrecision != null && timePrecision >= sourcePrecision;
        }

        @Override
        public String toString() {
            if ("numeric".equals(name) && precision != null) {
                return name + "(" + precision + "," + scale + ")";
            }
            Integer size = length != null ? length : timePrecision;
            return size == null ? name : name + "(" + size + ")";
        }
    }
}
