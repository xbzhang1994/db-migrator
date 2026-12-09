package com.sync.mysql2pgsql.converter;

import com.sync.mysql2pgsql.model.ColumnMetadata;
import com.sync.mysql2pgsql.model.TableMetadata;
import com.sync.mysql2pgsql.util.SqlUtils;
import org.springframework.util.DigestUtils;

import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

/** Restores PostgreSQL column semantics omitted by KDTS. */
final class PostgreSQLColumnAttributes {
    private static final Pattern ON_UPDATE = Pattern.compile(
            "(?i)(?:default_generated\\s+)?on\\s+update\\s+current_timestamp(?:\\(\\s*([0-6]?)\\s*\\))?");

    private static final String COLUMN_STATE = """
            SELECT a.attgenerated, pg_catalog.format_type(a.atttypid, a.atttypmod), a.attnotnull,
                   pg_catalog.col_description(a.attrelid, a.attnum),
                   a.atthasdef OR a.attidentity <> '' OR a.attacl IS NOT NULL
                   OR a.attoptions IS NOT NULL OR a.attfdwoptions IS NOT NULL OR NOT a.attislocal
                   OR a.attinhcount > 0 OR a.attcollation <> t.typcollation
                   OR coalesce(a.attstattarget, -1) <> -1 OR a.attstorage <> t.typstorage
                   OR coalesce(pg_catalog.to_jsonb(a)->>'attcompression', '') <> ''
                   OR c.relkind <> 'r' OR c.relispartition
                   OR EXISTS (SELECT 1 FROM pg_catalog.pg_inherits i WHERE i.inhparent = c.oid)
                   OR EXISTS (SELECT 1 FROM pg_catalog.pg_seclabel s WHERE s.classoid = 'pg_catalog.pg_class'::regclass
                              AND s.objoid = c.oid AND s.objsubid = a.attnum),
                   a.atttypid IN ('pg_catalog.timestamp'::regtype, 'pg_catalog.timestamptz'::regtype),
                   a.atttypmod, pg_catalog.row_security_active(a.attrelid)
            FROM pg_catalog.pg_attribute a
            JOIN pg_catalog.pg_type t ON t.oid = a.atttypid
            JOIN pg_catalog.pg_class c ON c.oid = a.attrelid
            WHERE a.attrelid = pg_catalog.to_regclass(?) AND a.attname = ? AND a.attnum > 0 AND NOT a.attisdropped
            """;

    private static final String COLUMN_DEPENDENCIES = """
            SELECT DISTINCT pg_catalog.pg_describe_object(d.classid, d.objid, d.objsubid),
                   coalesce(c.contype::text, ''), c.conname,
                   CASE
                     WHEN c.contype IN ('u', 'n') AND c.conislocal AND c.coninhcount = 0
                          AND c.conrelid = a.attrelid AND pg_catalog.obj_description(c.oid, 'pg_constraint') IS NULL
                          AND (c.contype = 'n' OR
                               (backing.reloptions IS NULL AND backing.reltablespace = 0
                                AND pg_catalog.obj_description(backing.oid, 'pg_class') IS NULL
                                AND NOT backing_index.indisclustered AND NOT backing_index.indisreplident))
                       THEN pg_catalog.pg_get_constraintdef(c.oid)
                     WHEN i.indrelid = a.attrelid AND i.indisvalid AND i.indisready AND i.indislive
                          AND NOT i.indisclustered AND NOT i.indisreplident
                          AND pg_catalog.obj_description(i.indexrelid, 'pg_class') IS NULL
                       THEN pg_catalog.pg_get_indexdef(i.indexrelid)
                   END
            FROM pg_catalog.pg_attribute a
            JOIN pg_catalog.pg_depend d ON d.refclassid = 'pg_catalog.pg_class'::regclass
                         AND d.refobjid = a.attrelid AND d.refobjsubid = a.attnum
            LEFT JOIN pg_catalog.pg_constraint c ON d.classid = 'pg_catalog.pg_constraint'::regclass AND d.objid = c.oid
            LEFT JOIN pg_catalog.pg_index i ON d.classid = 'pg_catalog.pg_class'::regclass AND d.objid = i.indexrelid
            LEFT JOIN pg_catalog.pg_class backing ON backing.oid = c.conindid
            LEFT JOIN pg_catalog.pg_index backing_index ON backing_index.indexrelid = c.conindid
            WHERE a.attrelid = pg_catalog.to_regclass(?) AND a.attname = ? AND a.attnum > 0 AND NOT a.attisdropped
            """;

    // PostgreSQL encodes ROW, BEFORE and UPDATE as the bits 1, 2 and 16.
    private static final String TRIGGER_STATE = """
            SELECT t.oid IS NOT NULL, p.oid IS NOT NULL,
                   t.tgfoid = p.oid AND t.tgtype = 19 AND t.tgenabled = 'O' AND NOT t.tgisinternal
                   AND t.tgqual IS NULL AND t.tgnargs = 0 AND t.tgattr = ''::pg_catalog.int2vector
                   AND p.prorettype = 'pg_catalog.trigger'::regtype AND NOT p.prosecdef AND l.lanname = 'plpgsql'
                   AND p.proconfig = ARRAY['search_path=pg_catalog'],
                   p.prosrc,
                   (
                       SELECT legacy.tgname FROM pg_catalog.pg_trigger legacy
                       JOIN pg_catalog.pg_proc routine ON routine.oid = legacy.tgfoid
                       JOIN pg_catalog.pg_class tbl ON tbl.oid = legacy.tgrelid
                       JOIN pg_catalog.pg_attribute a ON a.attrelid = tbl.oid AND a.attnum > 0 AND NOT a.attisdropped
                       WHERE legacy.tgrelid = names.tbl AND legacy.tgtype = 19 AND legacy.tgenabled IN ('O', 'A')
                         AND NOT legacy.tgisinternal AND routine.pronamespace = tbl.relnamespace
                         AND legacy.tgname = ('trg_' || tbl.relname || '_' || a.attname || '_update')::pg_catalog.name
                         AND routine.proname = ('fn_' || tbl.relname || '_' || a.attname || '_update')::pg_catalog.name
                       ORDER BY legacy.tgname LIMIT 1
                   )
            FROM (SELECT pg_catalog.to_regclass(?) AS tbl, pg_catalog.to_regprocedure(?) AS fn) names
            LEFT JOIN pg_catalog.pg_trigger t ON t.tgrelid = names.tbl AND t.tgname = ?
            LEFT JOIN pg_catalog.pg_proc p ON p.oid = names.fn
            LEFT JOIN pg_catalog.pg_language l ON l.oid = p.prolang
            """;

    private record ColumnState(String generation, String type, boolean notNull, String comment,
                               boolean hasAttributesToPreserve, boolean timestamp, int precision,
                               boolean rowSecurityActive) {
    }

    private record ColumnDependency(String definition, boolean notNull) {
    }

    private PostgreSQLColumnAttributes() {
    }

    static void apply(Connection target, List<TableMetadata> tables) throws SQLException {
        if (target.getAutoCommit()) {
            throw new SQLException("恢复 PostgreSQL 列属性需要目标 DDL 事务");
        }

        int version = target.getMetaData().getDatabaseMajorVersion();
        try (Statement ddl = target.createStatement();
             PreparedStatement columns = target.prepareStatement(COLUMN_STATE);
             PreparedStatement dependencies = target.prepareStatement(COLUMN_DEPENDENCIES);
             PreparedStatement triggers = target.prepareStatement(TRIGGER_STATE)) {
            for (TableMetadata table : tables) {
                List<ColumnMetadata> generated = table.getColumns().stream()
                        .filter(KingbaseColumnAttributes::isGenerated).toList();
                List<ColumnMetadata> onUpdate = table.getColumns().stream()
                        .filter(column -> column.getOnUpdateExpression() != null).toList();
                if (generated.isEmpty() && onUpdate.isEmpty()) {
                    continue;
                }

                String schema = SqlUtils.quoteIdentifier(table.getTargetSchema());
                String tableName = schema + "." + SqlUtils.quoteIdentifier(table.getTargetTable());
                // Keep metadata checks, the emptiness check and DDL under the same table lock.
                ddl.execute("LOCK TABLE " + tableName + (generated.isEmpty()
                        ? " IN SHARE ROW EXCLUSIVE MODE" : " IN ACCESS EXCLUSIVE MODE"));
                for (ColumnMetadata column : generated) {
                    restoreGeneratedColumn(ddl, columns, dependencies, version, table, tableName, column);
                }
                if (!onUpdate.isEmpty()) {
                    restoreUpdateTrigger(ddl, columns, triggers, table, schema, tableName, onUpdate);
                }
            }
        }
    }

    private static ColumnState columnState(PreparedStatement query, String tableName, ColumnMetadata column)
            throws SQLException {
        query.setString(1, tableName);
        query.setString(2, column.getColumnName());
        try (ResultSet result = query.executeQuery()) {
            if (!result.next()) {
                throw new SQLException("目标列不存在");
            }
            return new ColumnState(result.getString(1), result.getString(2), result.getBoolean(3), result.getString(4),
                    result.getBoolean(5), result.getBoolean(6), result.getInt(7), result.getBoolean(8));
        }
    }

    private static void restoreGeneratedColumn(Statement ddl, PreparedStatement columns, PreparedStatement dependencies,
                                               int version, TableMetadata table, String tableName, ColumnMetadata column)
            throws SQLException {
        String name = tableName + "." + SqlUtils.quoteIdentifier(column.getColumnName());
        try {
            String mode = column.getGenerationType() == null ? "" : column.getGenerationType().toUpperCase(Locale.ROOT);
            if (("STORED".equals(mode) && version < 12) || ("VIRTUAL".equals(mode) && version < 18)) {
                throw new SQLException("目标版本不支持 " + mode + " 生成列");
            }
            if (!"STORED".equals(mode) && !"VIRTUAL".equals(mode)) {
                throw new SQLException("不支持的生成列类型 " + mode);
            }

            ColumnState state = columnState(columns, tableName, column);
            if (!state.generation().isEmpty()) {
                if (!state.generation().equals("STORED".equals(mode) ? "s" : "v")) {
                    throw new SQLException("目标生成列类型与源列不一致");
                }
                return;
            }
            if (state.hasAttributesToPreserve() || column.isPrimaryKey()) {
                throw new SQLException("列具有无法保留的属性");
            }
            if (state.rowSecurityActive()) {
                throw new SQLException("行级安全策略影响目标表判空");
            }
            try (ResultSet existing = ddl.executeQuery("SELECT 1 FROM " + tableName + " LIMIT 1")) {
                if (existing.next()) {
                    throw new SQLException("目标表包含数据");
                }
            }
            String expression = KingbaseColumnAttributes.generationExpression(table, column, state.type());
            List<ColumnDependency> restore = dependencies(dependencies, tableName, column);
            String quoted = SqlUtils.quoteIdentifier(column.getColumnName());
            String notNull = (state.notNull() || !column.isNullable()) && restore.stream().noneMatch(ColumnDependency::notNull)
                    ? " NOT NULL" : "";
            ddl.execute("ALTER TABLE " + tableName + " DROP COLUMN " + quoted
                    + ", ADD COLUMN " + quoted + " " + state.type()
                    + " GENERATED ALWAYS AS (" + expression + ") " + mode + notNull);
            for (ColumnDependency dependency : restore) {
                ddl.execute(dependency.definition());
            }
            if (state.comment() != null) {
                ddl.execute("COMMENT ON COLUMN " + name + " IS " + literal(state.comment()));
            }
        } catch (SQLException failure) {
            throw columnAttributeError("无法恢复 PostgreSQL 生成列 " + name, failure);
        }
    }

    private static List<ColumnDependency> dependencies(PreparedStatement query, String tableName, ColumnMetadata column)
            throws SQLException {
        query.setString(1, tableName);
        query.setString(2, column.getColumnName());
        List<ColumnDependency> restore = new ArrayList<>();
        try (ResultSet rows = query.executeQuery()) {
            while (rows.next()) {
                String definition = rows.getString(4);
                if (definition == null) {
                    throw new SQLException("无法重建列依赖 " + rows.getString(1));
                }
                String constraint = rows.getString(3);
                if (constraint != null) {
                    definition = "ALTER TABLE " + tableName + " ADD CONSTRAINT "
                            + SqlUtils.quoteIdentifier(constraint) + " " + definition;
                }
                restore.add(new ColumnDependency(definition, "n".equals(rows.getString(2))));
            }
        }
        return restore;
    }

    private static void restoreUpdateTrigger(Statement ddl, PreparedStatement columns, PreparedStatement triggers,
                                             TableMetadata table, String schema, String tableName,
                                             List<ColumnMetadata> onUpdate) throws SQLException {
        try {
            String body = updateFunctionBody(columns, table, tableName, onUpdate);
            String tag = "mysql2pgsql_on_update_" + DigestUtils.md5DigestAsHex(tableName.getBytes(StandardCharsets.UTF_8));
            String quotedTag = SqlUtils.quoteIdentifier(tag);
            String function = schema + "." + quotedTag + "()";
            triggers.setString(1, tableName);
            triggers.setString(2, function);
            triggers.setString(3, tag);
            try (ResultSet state = triggers.executeQuery()) {
                state.next();
                String legacyTrigger = state.getString(5);
                if (legacyTrigger != null) {
                    throw new SQLException("检测到旧版 PostgreSQL 时间戳触发器 " + legacyTrigger);
                }
                if (state.getBoolean(1) || state.getBoolean(2)) {
                    if (!state.getBoolean(3) || !body.equals(state.getString(4))) {
                        throw new SQLException("现有时间戳触发器或函数的定义与源列属性不一致");
                    }
                    return;
                }
            }
            ddl.execute("CREATE FUNCTION " + function + " RETURNS trigger LANGUAGE plpgsql "
                    + "SET search_path TO pg_catalog AS " + literal(body));
            ddl.execute("CREATE TRIGGER " + quotedTag + " BEFORE UPDATE ON " + tableName
                    + " FOR EACH ROW EXECUTE FUNCTION " + function);
        } catch (SQLException failure) {
            throw columnAttributeError("无法恢复 PostgreSQL ON UPDATE " + tableName, failure);
        }
    }

    private static String updateFunctionBody(PreparedStatement columns, TableMetadata table, String tableName,
                                             List<ColumnMetadata> onUpdate) throws SQLException {
        List<String> regular = table.getColumns().stream().filter(column -> !KingbaseColumnAttributes.isGenerated(column))
                .map(column -> SqlUtils.quoteIdentifier(column.getColumnName())).toList();
        StringBuilder body = new StringBuilder("""
                BEGIN
                    IF pg_catalog.current_setting('mysql2pgsql.synchronizing', true) = 'on' THEN
                        RETURN NEW;
                    END IF;
                """);
        // Comparing the text representation also handles PostgreSQL types without an equality operator, such as json.
        body.append("    IF ROW(").append(rowFields("NEW", regular)).append(")::text COLLATE pg_catalog.\"C\"\n")
                .append("           IS DISTINCT FROM ROW(").append(rowFields("OLD", regular)).append(")::text THEN\n");
        for (ColumnMetadata column : onUpdate) {
            String quoted = SqlUtils.quoteIdentifier(column.getColumnName());
            try {
                Matcher expression = ON_UPDATE.matcher(column.getOnUpdateExpression().strip());
                if (!expression.matches()) {
                    throw new SQLException("不支持的 ON UPDATE 表达式");
                }
                int precision = expression.group(1) == null || expression.group(1).isEmpty()
                        ? 0 : Integer.parseInt(expression.group(1));
                ColumnState state = columnState(columns, tableName, column);
                if (!state.timestamp() || !state.generation().isEmpty()
                        || (state.precision() >= 0 && state.precision() < precision)) {
                    throw new SQLException("目标列类型或精度与源列属性不匹配");
                }
                body.append("        IF NEW.").append(quoted).append(" IS NOT DISTINCT FROM OLD.").append(quoted)
                        .append(" THEN\n            NEW.").append(quoted).append(" := CAST(pg_catalog.statement_timestamp()")
                        .append(" AS timestamp(").append(precision).append(") with time zone);\n")
                        .append("        END IF;\n");
            } catch (SQLException failure) {
                throw columnAttributeError("列 " + quoted, failure);
            }
        }
        return body.append("    END IF;\n    RETURN NEW;\nEND;").toString();
    }

    private static String rowFields(String row, List<String> fields) {
        return fields.stream().map(field -> row + "." + field).collect(Collectors.joining(", "));
    }

    private static String literal(String value) {
        return "E'" + value.replace("\\", "\\\\").replace("'", "''") + "'";
    }

    private static SQLException columnAttributeError(String context, SQLException failure) {
        return new SQLException(context + "，" + failure.getMessage(), failure.getSQLState(), failure);
    }
}
