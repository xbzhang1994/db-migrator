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
import java.util.List;
import java.util.Locale;
import java.util.Set;
import java.util.StringJoiner;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/** Restores supported MySQL column attributes omitted by KDTS. */
final class KingbaseColumnAttributes {
    private static final Pattern ON_UPDATE = Pattern.compile(
            "(?i)\\bon\\s+update\\s+current_timestamp(?:\\(([0-6])\\))?\\s*$");
    private static final Pattern EXPRESSION_TOKEN = Pattern.compile(
            "\\s+|`(?:``|[^`])+`|[A-Za-z_][A-Za-z0-9_$]*|[0-9]+|[()+*-]");
    private static final String BACKTICK_IDENTIFIER = "`((?:``|[^`])+)`";
    private static final String CASE_PREFIX = "(?i)\\s*\\(\\s*case\\s+when\\s*\\(\\s*"
            + BACKTICK_IDENTIFIER + "\\s*=\\s*([+-]?[0-9]+)\\s*\\)\\s*then\\s+";
    private static final String CASE_SUFFIX = "\\s+else\\s+null\\s+end\\s*\\)\\s*";
    private static final Pattern TEXT_CASE = Pattern.compile(CASE_PREFIX + BACKTICK_IDENTIFIER + CASE_SUFFIX);
    private static final Pattern INTEGER_CASE = Pattern.compile(CASE_PREFIX + "([+-]?[0-9]+)" + CASE_SUFFIX);
    private static final Pattern TARGET_TEXT_TYPE = Pattern.compile(
            "(?i)(?:character varying|varchar)(?:\\([0-9]+(?: (?:char|byte))?\\))?|text");
    private static final Set<String> SOURCE_TEXT_TYPES = Set.of("VARCHAR", "TINYTEXT", "TEXT", "MEDIUMTEXT", "LONGTEXT");
    private static final Set<String> SIGNED_INTEGER_TYPES = Set.of(
            "TINYINT", "SMALLINT", "MEDIUMINT", "INT", "INTEGER", "BIGINT");

    private static final String COLUMN_STATE = """
            SELECT a.attgenerated, pg_catalog.format_type(a.atttypid, a.atttypmod),
                   a.atthasdef OR a.attacl IS NOT NULL OR a.attinhcount > 0
                   OR EXISTS (SELECT 1 FROM unnest(a.attoptions) option WHERE option !~ '^column_id=[0-9]+$')
                   AS has_attributes_to_preserve,
                   n.nspname, c.collname
            FROM pg_catalog.pg_attribute a
            JOIN pg_catalog.pg_type t ON t.oid = a.atttypid
            LEFT JOIN pg_catalog.pg_collation c ON c.oid = a.attcollation AND c.oid <> t.typcollation
            LEFT JOIN pg_catalog.pg_namespace n ON n.oid = c.collnamespace
            WHERE a.attrelid = pg_catalog.to_regclass(?) AND a.attname = ? AND a.attnum > 0 AND NOT a.attisdropped
            """;

    private static final String COLUMN_DEPENDENCIES = """
            SELECT c.conname, CASE WHEN c.contype = 'u' AND c.conislocal AND c.coninhcount = 0
                       AND c.conrelid = a.attrelid AND NOT EXISTS (
                           SELECT 1 FROM pg_catalog.pg_depend dependent
                           WHERE ((dependent.refclassid = 'pg_catalog.pg_constraint'::regclass
                                      AND dependent.refobjid = c.oid)
                               OR (dependent.refclassid = 'pg_catalog.pg_class'::regclass
                                      AND dependent.refobjid = c.conindid))
                             AND NOT (dependent.classid = 'pg_catalog.pg_class'::regclass
                                      AND dependent.objid = c.conindid AND dependent.deptype = 'i')
                       ) THEN pg_catalog.pg_get_constraintdef(c.oid) END
            FROM pg_catalog.pg_attribute a
            JOIN pg_catalog.pg_depend d ON d.refclassid = 'pg_catalog.pg_class'::regclass
                         AND d.refobjid = a.attrelid AND d.refobjsubid = a.attnum
            LEFT JOIN pg_catalog.pg_constraint c ON d.classid = 'pg_catalog.pg_constraint'::regclass AND d.objid = c.oid
            WHERE a.attrelid = pg_catalog.to_regclass(?) AND a.attname = ? AND a.attnum > 0 AND NOT a.attisdropped
            """;

    private record UniqueConstraint(String name, String definition) {
    }

    private KingbaseColumnAttributes() {
    }

    static void apply(Connection target, List<TableMetadata> tables) throws SQLException {
        if (target.getAutoCommit()) {
            throw new SQLException("恢复人大金仓列属性需要目标 DDL 事务");
        }

        try (Statement ddl = target.createStatement();
             PreparedStatement query = target.prepareStatement(COLUMN_STATE);
             PreparedStatement dependencies = target.prepareStatement(COLUMN_DEPENDENCIES)) {
            for (TableMetadata table : tables) {
                String tableName = SqlUtils.quoteIdentifier(table.getTargetSchema()) + "."
                        + SqlUtils.quoteIdentifier(table.getTargetTable());
                for (ColumnMetadata column : table.getColumns()) {
                    if (isGenerated(column)) {
                        restoreGeneration(ddl, query, dependencies, table, tableName, column);
                    }
                    if (column.getOnUpdateExpression() != null) {
                        applyOnUpdate(ddl, tableName, column);
                    }
                }
            }
        }
    }

    private static void applyOnUpdate(Statement ddl, String tableName, ColumnMetadata column) throws SQLException {
        Matcher clause = ON_UPDATE.matcher(column.getOnUpdateExpression());
        String columnName = SqlUtils.quoteIdentifier(column.getColumnName());
        if (!clause.find()) {
            throw new SQLException("不支持的 ON UPDATE 属性: " + tableName + "." + columnName);
        }
        String precision = clause.group(1) == null ? "" : "(" + clause.group(1) + ")";
        ddl.execute("ALTER TABLE " + tableName + " ALTER COLUMN " + columnName
                + " SET ON UPDATE CURRENT_TIMESTAMP" + precision);
    }

    private static void restoreGeneration(Statement ddl, PreparedStatement query, PreparedStatement dependencies,
                                          TableMetadata table,
                                          String tableName, ColumnMetadata column) throws SQLException {
        // Check dependencies and emptiness under the same lock used by the column replacement.
        ddl.execute("LOCK TABLE " + tableName + " IN ACCESS EXCLUSIVE MODE");
        query.setString(1, tableName);
        query.setString(2, column.getColumnName());
        try (ResultSet result = query.executeQuery()) {
            if (!result.next()) {
                throw generationError(table, column, "目标列不存在");
            }
            if (!result.getString(1).isEmpty()) {
                return;
            }
            // 金仓 V9 以 STORED 保留生成值及依赖它的唯一约束。表达式仍须通过下方白名单。
            if (!"STORED".equalsIgnoreCase(column.getGenerationType())
                    && !"VIRTUAL".equalsIgnoreCase(column.getGenerationType())) {
                throw generationError(table, column, "无法确定源生成列的存储方式");
            }
            String columnName = column.getColumnName();
            if (result.getBoolean(3) || column.isPrimaryKey()) {
                throw generationError(table, column, "列具有依赖或其它需要保留的属性");
            }
            String targetType = result.getString(2);
            String expression = generationExpression(table, column, targetType);
            List<UniqueConstraint> constraints = uniqueConstraints(dependencies, table, tableName, column);
            var sourceIndexes = table.getIndexes().stream().filter(index -> index.getColumns().contains(columnName)).toList();
            if (sourceIndexes.stream().anyMatch(index -> !index.isUnique()) || sourceIndexes.size() > constraints.size()) {
                throw generationError(table, column, "源索引无法通过已迁移的唯一约束保留");
            }
            try (ResultSet existing = ddl.executeQuery("SELECT 1 FROM " + tableName + " LIMIT 1")) {
                if (existing.next()) {
                    throw generationError(table, column, "目标表包含数据");
                }
            }
            String quoted = SqlUtils.quoteIdentifier(columnName);
            String notNull = column.isNullable() ? "" : " NOT NULL";
            String collationName = result.getString(5);
            String collation = collationName == null ? "" : " COLLATE " + SqlUtils.quoteIdentifier(result.getString(4))
                    + "." + SqlUtils.quoteIdentifier(collationName);
            ddl.execute("ALTER TABLE " + tableName + " DROP COLUMN " + quoted
                    + ", ADD COLUMN " + quoted + " " + targetType + collation
                    + " GENERATED ALWAYS AS (" + expression + ") STORED" + notNull);
            for (UniqueConstraint constraint : constraints) {
                ddl.execute("ALTER TABLE " + tableName + " ADD CONSTRAINT " + SqlUtils.quoteIdentifier(constraint.name())
                        + " " + constraint.definition());
            }
        }
    }

    private static List<UniqueConstraint> uniqueConstraints(PreparedStatement query, TableMetadata table,
                                                             String tableName, ColumnMetadata column) throws SQLException {
        query.setString(1, tableName);
        query.setString(2, column.getColumnName());
        try (ResultSet rows = query.executeQuery()) {
            List<UniqueConstraint> constraints = new ArrayList<>();
            while (rows.next()) {
                String definition = rows.getString(2);
                if (definition == null) {
                    throw generationError(table, column, "列具有无法重建的依赖");
                }
                constraints.add(new UniqueConstraint(rows.getString(1), definition));
            }
            return constraints;
        }
    }

    static String generationExpression(TableMetadata table, ColumnMetadata column, String targetType)
            throws SQLException {
        String expression = column.getGenerationExpression();
        if (isSignedInteger(column) && SIGNED_INTEGER_TYPES.contains(targetType.toUpperCase(Locale.ROOT))) {
            Matcher integerCase = INTEGER_CASE.matcher(expression == null ? "" : expression);
            if (integerCase.matches()) {
                return caseExpression(table, column, integerCase, caseNumber(table, column, integerCase.group(3)));
            }
            return integralExpression(table, column);
        }
        if (isSourceText(column) && TARGET_TEXT_TYPE.matcher(targetType).matches()) {
            Matcher textCase = TEXT_CASE.matcher(expression == null ? "" : expression);
            if (textCase.matches()) {
                ColumnMetadata value = resolveColumn(table, column, textCase.group(3).replace("``", "`"));
                if (isSourceText(value) && !isGenerated(value)) {
                    return caseExpression(table, column, textCase, SqlUtils.quoteIdentifier(value.getColumnName()));
                }
            }
        }
        throw generationError(table, column, "类型或生成表达式超出已验证范围");
    }

    private static String caseExpression(TableMetadata table, ColumnMetadata column, Matcher match, String value)
            throws SQLException {
        ColumnMetadata flag = resolveColumn(table, column, match.group(1).replace("``", "`"));
        if (!isSignedInteger(flag) || isGenerated(flag)) {
            throw generationError(table, column, "CASE 条件只支持普通有符号整数列");
        }
        return "CASE WHEN " + SqlUtils.quoteIdentifier(flag.getColumnName()) + "::bigint = "
                + caseNumber(table, column, match.group(2)) + " THEN " + value + " ELSE NULL END";
    }

    private static String caseNumber(TableMetadata table, ColumnMetadata column, String text) throws SQLException {
        try {
            return Long.toString(Long.parseLong(text));
        } catch (NumberFormatException exception) {
            throw generationError(table, column, "CASE 的整数常量超出有符号 64 位范围");
        }
    }

    private static String integralExpression(TableMetadata table, ColumnMetadata column) throws SQLException {
        String expression = column.getGenerationExpression();
        if (expression == null || expression.isBlank()) {
            throw generationError(table, column, "缺少生成表达式");
        }
        Matcher tokens = EXPRESSION_TOKEN.matcher(expression);
        StringJoiner rewritten = new StringJoiner(" ");
        int offset = 0;
        int depth = 0;
        while (offset < expression.length()) {
            tokens.region(offset, expression.length());
            if (!tokens.lookingAt()) {
                throw generationError(table, column, "生成表达式超出已验证的整数运算范围");
            }
            offset = tokens.end();
            String token = tokens.group();
            if (token.isBlank()) {
                continue;
            }
            char first = token.charAt(0);
            if (first == '(' || first == ')') {
                depth += first == '(' ? 1 : -1;
                if (depth < 0) {
                    throw generationError(table, column, "生成表达式的括号不匹配");
                }
                rewritten.add(token);
            } else if (first == '+' || first == '-' || first == '*') {
                rewritten.add(token);
            } else if (first >= '0' && first <= '9') {
                try {
                    rewritten.add(Long.toString(Long.parseLong(token)) + "::bigint");
                } catch (NumberFormatException exception) {
                    throw generationError(table, column, "整数常量超出有符号 64 位范围");
                }
            } else {
                String reference = first == '`' ? token.substring(1, token.length() - 1).replace("``", "`") : token;
                ColumnMetadata input = resolveColumn(table, column, reference);
                if (!isSignedInteger(input) || isGenerated(input)) {
                    throw generationError(table, column, "只支持引用普通有符号整数列");
                }
                rewritten.add(SqlUtils.quoteIdentifier(input.getColumnName()) + "::bigint");
            }
        }
        if (depth != 0 || rewritten.length() == 0) {
            throw generationError(table, column, "生成表达式为空或括号不匹配");
        }
        return rewritten.toString();
    }

    private static boolean isSignedInteger(ColumnMetadata column) {
        String type = column.getDataType();
        return type != null && SIGNED_INTEGER_TYPES.contains(type.toUpperCase(Locale.ROOT));
    }

    private static boolean isSourceText(ColumnMetadata column) {
        String type = column.getDataType();
        return type != null && SOURCE_TEXT_TYPES.contains(type.toUpperCase(Locale.ROOT));
    }

    private static ColumnMetadata resolveColumn(TableMetadata table, ColumnMetadata column, String name) throws SQLException {
        return table.getColumns().stream().filter(candidate -> candidate.getColumnName().equalsIgnoreCase(name))
                .findFirst().orElseThrow(() -> generationError(table, column, "表达式引用了未知列"));
    }

    static boolean isGenerated(ColumnMetadata column) {
        String expression = column.getGenerationExpression();
        String type = column.getGenerationType();
        return (expression != null && !expression.isBlank()) || (type != null && !type.isBlank());
    }

    private static SQLException generationError(TableMetadata table, ColumnMetadata column, String message) {
        return new SQLException("无法恢复生成列 " + table.getFullTargetName() + "." + column.getColumnName()
                + "，" + message);
    }
}
