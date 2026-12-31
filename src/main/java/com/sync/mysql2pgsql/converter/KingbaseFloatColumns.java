package com.sync.mysql2pgsql.converter;

import com.sync.mysql2pgsql.model.ColumnMetadata;
import com.sync.mysql2pgsql.model.TableMetadata;
import com.sync.mysql2pgsql.util.SqlUtils;
import org.springframework.util.DigestUtils;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.StringJoiner;
import java.util.regex.Pattern;

/** 恢复并校验 MySQL 显式声明的 FLOAT(M,D) 和 DOUBLE(M,D)。 */
final class KingbaseFloatColumns {
    private static final Pattern SCALED_TYPE = Pattern.compile(
            "(?i)(float|double)\\(([0-9]{1,3}),\\s*([0-9]{1,2})\\)( unsigned)?( zerofill)?");
    private static final Pattern FLOAT_TYPE = Pattern.compile("(?i)(float|double)( unsigned)?");
    private static final String ATTRIBUTE = """
            SELECT t.typname, a.atttypmod, EXISTS (
                SELECT 1 FROM pg_catalog.pg_constraint c WHERE c.conrelid = a.attrelid
                    AND c.conname = ? AND c.contype = 'c' AND c.convalidated AND a.attnum = ANY(c.conkey)
            )
            FROM pg_catalog.pg_attribute a JOIN pg_catalog.pg_type t ON t.oid = a.atttypid
            WHERE a.attrelid = pg_catalog.to_regclass(?) AND a.attname = ? AND a.attnum > 0 AND NOT a.attisdropped
            """;

    private record RangeConstraint(String name, String expression) {
    }

    private record ScaledColumn(String name, boolean doublePrecision, int precision, int scale, boolean unsigned) {
        String sqlType() {
            return (doublePrecision ? "DOUBLE" : "FLOAT") + "(" + precision + "," + scale + ")";
        }

        String catalogType() {
            return doublePrecision ? "float8" : "float4";
        }

        int typeModifier() {
            // 金仓将精度和标度分别保存在高低 16 位，再加 4 字节头。
            return (precision << 16 | scale) + 4;
        }

        RangeConstraint rangeConstraint() {
            String source = name + "\n" + sqlType() + "\n" + unsigned;
            String quoted = SqlUtils.quoteIdentifier(name);
            BigDecimal limit = BigDecimal.ONE.scaleByPowerOfTen(precision - scale);
            BigDecimal upper = limit.subtract(BigDecimal.ONE.scaleByPowerOfTen(-scale));
            // 例如 FLOAT(10,2) 的 99999999.99 转为 float4 会变成 100000000，必须排除该边界。
            double storedUpper = doublePrecision ? upper.doubleValue() : upper.floatValue();
            if (storedUpper >= limit.doubleValue()) {
                String lower = unsigned ? " >= 0" : " > '-" + limit.toPlainString() + "'::float8";
                String check = quoted + lower + " AND " + quoted + " < '" + limit.toPlainString() + "'::float8";
                // 旧版 BETWEEN 可能放行已舍入到上限的值。新约束单独命名，保留已有约束和依赖。
                String signature = source + "\n" + check;
                return new RangeConstraint("chk_mysql_float_v2_"
                        + DigestUtils.md5DigestAsHex(signature.getBytes(StandardCharsets.UTF_8)), check);
            }
            // 边界可表示时规则未改变，沿用原约束名，避免已有 DOUBLE(10,2) 被迫重做全量。
            String comparisonType = catalogType();
            String minimum = unsigned ? "0" : upper.negate().toPlainString();
            String check = quoted + " BETWEEN '" + minimum + "'::" + comparisonType
                    + " AND '" + upper.toPlainString() + "'::" + comparisonType;
            return new RangeConstraint("chk_mysql_float_"
                    + DigestUtils.md5DigestAsHex(source.getBytes(StandardCharsets.UTF_8)), check);
        }
    }

    private record ColumnState(String type, int modifier, boolean rangeConstraint) {
        boolean matches(ScaledColumn column) {
            return column.catalogType().equals(type) && column.typeModifier() == modifier && rangeConstraint;
        }
    }

    private KingbaseFloatColumns() {
    }

    static void apply(Connection target, List<TableMetadata> tables) throws SQLException {
        if (target.getAutoCommit()) {
            throw new SQLException("恢复金仓浮点列精度需要目标 DDL 事务");
        }
        inspect(target, tables, true);
    }

    static void verify(Connection target, List<TableMetadata> tables) throws SQLException {
        inspect(target, tables, false);
    }

    private static void inspect(Connection target, List<TableMetadata> tables, boolean apply) throws SQLException {
        for (TableMetadata table : tables) {
            List<ScaledColumn> columns = scaledColumns(table);
            if (columns.isEmpty()) {
                continue;
            }
            String name = SqlUtils.quoteIdentifier(table.getTargetSchema()) + "."
                    + SqlUtils.quoteIdentifier(table.getTargetTable());
            try (PreparedStatement query = target.prepareStatement(ATTRIBUTE)) {
                var states = readColumns(query, name, columns);
                var incomplete = columns.stream().filter(column -> !states.get(column).matches(column)).toList();
                if (incomplete.isEmpty()) {
                    continue;
                }
                if (!apply) {
                    var column = incomplete.getFirst();
                    throw mismatch(name, column, "目标精度、标度或范围约束不匹配，请先执行全量结构同步");
                }
                try (Statement ddl = target.createStatement()) {
                    ddl.execute("LOCK TABLE " + name + " IN ACCESS EXCLUSIVE MODE");
                    restore(ddl, name, columns, readColumns(query, name, columns));
                }
                var restored = readColumns(query, name, columns);
                for (ScaledColumn column : columns) {
                    if (!restored.get(column).matches(column)) {
                        throw mismatch(name, column, "目标未保留精度、标度或范围约束");
                    }
                }
            }
        }
    }

    private static List<ScaledColumn> scaledColumns(TableMetadata table) throws SQLException {
        List<ScaledColumn> result = new ArrayList<>();
        for (ColumnMetadata column : table.getColumns()) {
            String declaration = column.getDeclaredType();
            if (declaration == null || declaration.isBlank()) {
                // JDBC 数字精度无法区分普通浮点列与显式指定小数位的列。
                if (column.getDataType() != null && FLOAT_TYPE.matcher(column.getDataType()).matches()) {
                    throw new SQLException("缺少 MySQL 浮点列的 COLUMN_TYPE，无法校验精度 "
                            + table.getFullSourceName() + "." + column.getColumnName());
                }
                continue;
            }
            var matcher = SCALED_TYPE.matcher(declaration.trim());
            if (matcher.matches()) {
                result.add(new ScaledColumn(column.getColumnName(), "double".equalsIgnoreCase(matcher.group(1)),
                        Integer.parseInt(matcher.group(2)), Integer.parseInt(matcher.group(3)),
                        matcher.group(4) != null || matcher.group(5) != null));
            }
        }
        return result;
    }

    private static Map<ScaledColumn, ColumnState> readColumns(PreparedStatement query, String table,
                                                               List<ScaledColumn> columns) throws SQLException {
        Map<ScaledColumn, ColumnState> states = new HashMap<>();
        query.setString(2, table);
        for (ScaledColumn column : columns) {
            query.setString(1, column.rangeConstraint().name());
            query.setString(3, column.name());
            try (ResultSet rows = query.executeQuery()) {
                if (!rows.next()) {
                    throw mismatch(table, column, "目标列不存在");
                }
                states.put(column, new ColumnState(rows.getString(1), rows.getInt(2), rows.getBoolean(3)));
            }
        }
        return states;
    }

    private static void restore(Statement ddl, String table, List<ScaledColumn> columns,
                                Map<ScaledColumn, ColumnState> states) throws SQLException {
        StringJoiner changes = new StringJoiner(", ");
        for (ScaledColumn column : columns) {
            var state = states.get(column);
            // KDTS 1.0.5.337 也可能把 FLOAT(M,D) 建为无精度的 float8。缩窄前仍逐值检查。
            boolean kdtsFloat = !column.doublePrecision() && "float8".equals(state.type()) && state.modifier() == -1;
            boolean compatible = column.catalogType().equals(state.type())
                    && (state.modifier() == -1 || state.modifier() == column.typeModifier());
            if (!compatible && !kdtsFloat) {
                throw mismatch(table, column, "目标字段已定义为不同的类型或精度");
            }
            String name = SqlUtils.quoteIdentifier(column.name());
            if (state.modifier() == -1) {
                String cast = "CAST(" + name + " AS " + column.sqlType() + ")";
                verifyExistingValues(ddl, table, column, name, cast);
                changes.add("ALTER COLUMN " + name + " TYPE " + column.sqlType() + " USING " + cast);
            }
            if (!state.rangeConstraint()) {
                // 原生浮点类型可能把输入舍入到范围外，还需检查最终存储值。
                var constraint = column.rangeConstraint();
                changes.add("ADD CONSTRAINT " + SqlUtils.quoteIdentifier(constraint.name())
                        + " CHECK (" + constraint.expression() + ")");
            }
        }
        if (changes.length() != 0) {
            ddl.execute("ALTER TABLE " + table + " " + changes);
        }
    }

    private static void verifyExistingValues(Statement ddl, String table, ScaledColumn column, String name,
                                             String cast) throws SQLException {
        boolean changes;
        try (ResultSet existing = ddl.executeQuery("SELECT 1 FROM " + table + " WHERE "
                + name + " IS DISTINCT FROM " + cast + " LIMIT 1")) {
            changes = existing.next();
        } catch (SQLException error) {
            throw new SQLException("无法在保留历史值的情况下恢复金仓列 " + table + "." + name
                    + " 的 " + column.sqlType(), error.getSQLState(), error);
        }
        if (changes) {
            throw mismatch(table, column, "恢复精度会改变已有值");
        }
    }

    private static SQLException mismatch(String table, ScaledColumn column, String reason) {
        return new SQLException("金仓列 " + table + "." + SqlUtils.quoteIdentifier(column.name())
                + " 需要 " + column.sqlType() + " 及取值范围约束。 " + reason);
    }
}
