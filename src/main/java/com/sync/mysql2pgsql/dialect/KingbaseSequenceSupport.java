package com.sync.mysql2pgsql.dialect;

import com.sync.mysql2pgsql.model.ColumnMetadata;
import com.sync.mysql2pgsql.model.TableMetadata;
import com.sync.mysql2pgsql.util.SqlUtils;

import java.math.BigInteger;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/** Reconciles KDTS-owned sequences with MySQL AUTO_INCREMENT and the rows copied by JDBC. */
public final class KingbaseSequenceSupport {
    private static final BigInteger UNSIGNED_OFFSET = BigInteger.ONE.shiftLeft(Long.SIZE - 1);
    private static final BigInteger UNSIGNED_MAX = UNSIGNED_OFFSET.shiftLeft(1).subtract(BigInteger.ONE);
    private static final String UNSIGNED_DEFAULT_EXPRESSION =
            "::numeric(20,0) + '" + UNSIGNED_OFFSET + "'::numeric";

    private KingbaseSequenceSupport() {
    }

    /**
     * Widens KDTS BIGSERIAL columns while preserving their owned sequence.
     * The caller opens and commits the target DDL transaction.
     */
    public static void prepareUnsignedColumns(Connection source, Connection target, List<TableMetadata> tables)
            throws SQLException {
        List<TableMetadata> unsignedTables = tables.stream()
                .filter(table -> table.getColumns().stream().anyMatch(KingbaseSequenceSupport::isUnsignedBigintAuto))
                .toList();
        if (unsignedTables.isEmpty()) {
            return;
        }
        if (target.getAutoCommit()) {
            throw new SQLException("Kingbase unsigned AUTO_INCREMENT preparation requires a target DDL transaction");
        }

        Map<TargetColumn, OwnedSequence> owned = new HashMap<>();
        for (OwnedSequence sequence : findOwnedSequences(target, unsignedTables)) {
            owned.put(sequence.column(), sequence);
        }
        try (PreparedStatement sourceCounter = source.prepareStatement("""
                SELECT AUTO_INCREMENT
                FROM information_schema.TABLES
                WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ?
                """)) {
            for (TableMetadata table : unsignedTables) {
                for (ColumnMetadata column : table.getColumns()) {
                    if (!isUnsignedBigintAuto(column)) {
                        continue;
                    }
                    TargetColumn targetColumn = new TargetColumn(
                            table.getTargetSchema(), table.getTargetTable(), column.getColumnName());
                    OwnedSequence sequence = owned.get(targetColumn);
                    if (sequence == null || sequence.identity()) {
                        throw new SQLException("KDTS did not create an owned SERIAL sequence for " + targetColumn.sql());
                    }
                    prepareUnsignedColumn(target, sequence, readSourceCounter(sourceCounter, table));
                }
            }
        }
    }

    private static boolean isUnsignedBigintAuto(ColumnMetadata column) {
        return column.isAutoIncrement() && "BIGINT UNSIGNED".equalsIgnoreCase(column.getDataType());
    }

    private static BigInteger readSourceCounter(PreparedStatement query, TableMetadata table) throws SQLException {
        query.setString(1, table.getSourceDatabase());
        query.setString(2, table.getSourceTable());
        try (ResultSet rows = query.executeQuery()) {
            if (!rows.next()) {
                throw new SQLException("Could not read MySQL AUTO_INCREMENT for " + table.getFullSourceName());
            }
            String value = rows.getString(1);
            return value == null ? BigInteger.ONE : new BigInteger(value);
        }
    }

    private static void prepareUnsignedColumn(Connection target, OwnedSequence sequence, BigInteger sourceNext)
            throws SQLException {
        TargetColumn column = sequence.column();
        // Serialize the table change with inserts, and the counter change with direct nextval calls.
        execute(target, "LOCK TABLE " + column.tableSql() + " IN ACCESS EXCLUSIVE MODE");
        lockSequence(target, sequence);
        SequencePosition position = readPosition(target, sequence);
        BigInteger next = position.next().add(sequence.offset()).max(sourceNext).max(BigInteger.ONE);
        BigInteger maximum = readMaximum(target, column);
        if (maximum != null) {
            next = next.max(maximum.add(BigInteger.ONE));
        }
        if (next.compareTo(UNSIGNED_MAX.add(BigInteger.ONE)) > 0) {
            throw new SQLException("AUTO_INCREMENT exceeds the MySQL BIGINT UNSIGNED range for " + column.sql());
        }
        if (sequence.shiftedUnsigned()) {
            if (next.compareTo(position.next().add(UNSIGNED_OFFSET)) > 0) {
                restartSequence(target, sequence, next.subtract(UNSIGNED_OFFSET), position.maximum());
            }
            return;
        }

        String alterColumn = "ALTER TABLE " + column.tableSql() + " ALTER COLUMN " + column.nameSql();
        execute(target, alterColumn + " DROP DEFAULT");
        if (!sequence.unsignedType()) {
            execute(target, alterColumn + " TYPE BIGINT UNSIGNED USING " + column.nameSql() + "::BIGINT UNSIGNED");
        }

        // A signed sequence spans the unsigned range when its values are shifted by 2^63.
        String sequenceRef = sequence.regclassSql();
        String shiftedNext = "(pg_catalog.nextval(" + sequenceRef + ")::numeric(20,0) + " + UNSIGNED_OFFSET + ")";
        BigInteger encodedNext = next.subtract(UNSIGNED_OFFSET);
        BigInteger signedMaximum = BigInteger.valueOf(Long.MAX_VALUE);
        execute(target, "ALTER SEQUENCE " + sequence.name() + " AS BIGINT INCREMENT BY 1"
                + " MINVALUE " + Long.MIN_VALUE + " MAXVALUE " + Long.MAX_VALUE
                + " START WITH " + (Long.MIN_VALUE + 1) + " CACHE 1 NO CYCLE"
                + " RESTART WITH " + encodedNext.min(signedMaximum));
        if (encodedNext.compareTo(signedMaximum) > 0) {
            execute(target, "SELECT pg_catalog.nextval(" + sequenceRef + ")");
        }
        execute(target, alterColumn + " SET DEFAULT (" + shiftedNext + "::BIGINT UNSIGNED)");
    }

    /**
     * Advances owned SERIAL and IDENTITY sequences beyond explicitly inserted rows.
     * Metadata loaded from the progress store may omit column details.
     */
    public static void adjustOwnedSequences(Connection target, List<TableMetadata> tables) throws SQLException {
        List<OwnedSequence> sequences = findOwnedSequences(target, tables);
        if (!target.getAutoCommit()) {
            for (OwnedSequence sequence : sequences) {
                adjustSequence(target, sequence);
            }
            return;
        }

        SQLException failure = null;
        boolean canRestoreAutoCommit = true;
        target.setAutoCommit(false);
        try {
            for (OwnedSequence sequence : sequences) {
                try {
                    adjustSequence(target, sequence);
                    target.commit();
                } catch (SQLException error) {
                    try {
                        target.rollback();
                    } catch (SQLException rollbackError) {
                        canRestoreAutoCommit = false;
                        error.addSuppressed(rollbackError);
                        throw error;
                    }
                    SQLException detail = new SQLException("Could not advance the Kingbase sequence for "
                            + sequence.column().sql(), error.getSQLState(), error.getErrorCode(), error);
                    if (failure == null) {
                        failure = detail;
                    } else {
                        failure.addSuppressed(detail);
                    }
                }
            }
        } finally {
            if (canRestoreAutoCommit) {
                target.setAutoCommit(true);
            }
        }
        if (failure != null) {
            throw failure;
        }
    }

    private static void adjustSequence(Connection target, OwnedSequence sequence) throws SQLException {
        TargetColumn column = sequence.column();
        BigInteger maximum = readMaximum(target, column);
        if (maximum == null || maximum.subtract(sequence.offset()).compareTo(readPosition(target, sequence).next()) < 0) {
            return;
        }

        execute(target, "LOCK TABLE " + column.tableSql() + " IN SHARE ROW EXCLUSIVE MODE");
        lockSequence(target, sequence);
        maximum = readMaximum(target, column);
        if (maximum == null) {
            return;
        }
        BigInteger encodedMaximum = maximum.subtract(sequence.offset());
        SequencePosition position = readPosition(target, sequence);
        if (encodedMaximum.compareTo(position.next()) < 0) {
            return;
        }
        if (encodedMaximum.compareTo(position.maximum()) > 0) {
            throw new SQLException("Existing values exceed the Kingbase sequence range for " + column.sql());
        }
        restartSequence(target, sequence, encodedMaximum.add(BigInteger.valueOf(position.increment())),
                position.maximum());
    }

    private static BigInteger readMaximum(Connection target, TargetColumn column) throws SQLException {
        String sql = "SELECT MAX(" + column.nameSql() + ")::text FROM " + column.tableSql();
        try (Statement query = target.createStatement(); ResultSet rows = query.executeQuery(sql)) {
            rows.next();
            String value = rows.getString(1);
            return value == null ? null : new BigInteger(value);
        }
    }

    private static SequencePosition readPosition(Connection target, OwnedSequence sequence) throws SQLException {
        String sql = "SELECT last_value, is_called, seq.seqincrement, seq.seqmax FROM "
                + sequence.name() + " CROSS JOIN pg_catalog.pg_sequence seq WHERE seq.seqrelid = "
                + sequence.regclassSql();
        try (Statement query = target.createStatement(); ResultSet rows = query.executeQuery(sql)) {
            if (!rows.next() || rows.getLong(3) <= 0) {
                throw new SQLException("Expected an ascending Kingbase sequence for " + sequence.column().sql());
            }
            long increment = rows.getLong(3);
            BigInteger last = BigInteger.valueOf(rows.getLong(1));
            BigInteger maximum = BigInteger.valueOf(rows.getLong(4));
            BigInteger next = rows.getBoolean(2) ? last.add(BigInteger.valueOf(increment)) : last;
            return new SequencePosition(next, maximum, increment);
        }
    }

    private static void lockSequence(Connection target, OwnedSequence sequence) throws SQLException {
        // ALTER SEQUENCE locks the sequence until commit. Matching its increment leaves the counter in place.
        execute(target, "ALTER SEQUENCE " + sequence.name() + " INCREMENT BY " + sequence.increment());
    }

    private static void restartSequence(Connection target, OwnedSequence sequence, BigInteger next, BigInteger maximum)
            throws SQLException {
        // RESTART is transactional and invalidates other sessions' cached values.
        execute(target, "ALTER SEQUENCE " + sequence.name() + " RESTART WITH " + next.min(maximum));
        if (next.compareTo(maximum) > 0) {
            execute(target, "SELECT pg_catalog.nextval(" + sequence.regclassSql() + ")");
        }
    }

    private static List<OwnedSequence> findOwnedSequences(Connection target, List<TableMetadata> tables)
            throws SQLException {
        if (tables.isEmpty()) {
            return List.of();
        }
        // 金仓 V009R003 的 int16 缺少 DISTINCT 所需的等值运算符，先转为文本再由 JDBC 读取整数。
        String sql = """
                SELECT DISTINCT ns.nspname, tbl.relname, col.attname, seq_ns.nspname, seq.relname,
                       col.attidentity <> '', typ.typname = 'uint8',
                       pg_catalog.pg_get_expr(def.adbin, def.adrelid),
                       seq_options.seqincrement::text, seq_options.seqmin::text
                FROM unnest(?::text[], ?::text[]) AS requested(schema_name, table_name)
                JOIN pg_catalog.pg_namespace ns ON ns.nspname = requested.schema_name
                JOIN pg_catalog.pg_class tbl ON tbl.relnamespace = ns.oid AND tbl.relname = requested.table_name
                JOIN pg_catalog.pg_attribute col ON col.attrelid = tbl.oid AND col.attnum > 0 AND NOT col.attisdropped
                JOIN pg_catalog.pg_type typ ON typ.oid = col.atttypid
                JOIN pg_catalog.pg_depend owned ON owned.refobjid = tbl.oid AND owned.refobjsubid = col.attnum
                    AND owned.classid = 'pg_catalog.pg_class'::pg_catalog.regclass
                    AND owned.refclassid = 'pg_catalog.pg_class'::pg_catalog.regclass
                    AND owned.objsubid = 0 AND owned.deptype IN ('a', 'i')
                JOIN pg_catalog.pg_class seq ON seq.oid = owned.objid AND seq.relkind = 'S'
                JOIN pg_catalog.pg_namespace seq_ns ON seq_ns.oid = seq.relnamespace
                JOIN pg_catalog.pg_sequence seq_options ON seq_options.seqrelid = seq.oid
                LEFT JOIN pg_catalog.pg_attrdef def ON def.adrelid = tbl.oid AND def.adnum = col.attnum
                ORDER BY 1, 2, 3
                """;
        var schemas = target.createArrayOf("text", tables.stream().map(TableMetadata::getTargetSchema).toArray());
        try {
            var names = target.createArrayOf("text", tables.stream().map(TableMetadata::getTargetTable).toArray());
            try (PreparedStatement query = target.prepareStatement(sql)) {
                query.setArray(1, schemas);
                query.setArray(2, names);
                try (ResultSet rows = query.executeQuery()) {
                    List<OwnedSequence> result = new ArrayList<>();
                    while (rows.next()) {
                        TargetColumn column = new TargetColumn(rows.getString(1), rows.getString(2), rows.getString(3));
                        String name = qualifiedName(rows.getString(4), rows.getString(5));
                        String defaultExpression = rows.getString(8);
                        boolean unsignedType = rows.getBoolean(7);
                        boolean shiftedUnsigned = unsignedType && rows.getLong(10) == Long.MIN_VALUE
                                && defaultExpression != null
                                && defaultExpression.contains(UNSIGNED_DEFAULT_EXPRESSION);
                        result.add(new OwnedSequence(column, name, rows.getBoolean(6), unsignedType,
                                shiftedUnsigned, rows.getLong(9)));
                    }
                    return result;
                }
            } finally {
                names.free();
            }
        } finally {
            schemas.free();
        }
    }

    private static void execute(Connection target, String sql) throws SQLException {
        try (Statement statement = target.createStatement()) {
            statement.execute(sql);
        }
    }

    private static String qualifiedName(String schema, String name) {
        return SqlUtils.quoteIdentifier(schema) + "." + SqlUtils.quoteIdentifier(name);
    }

    private record TargetColumn(String schema, String table, String name) {
        String tableSql() {
            return qualifiedName(schema, table);
        }

        String nameSql() {
            return SqlUtils.quoteIdentifier(name);
        }

        String sql() {
            return tableSql() + "." + nameSql();
        }
    }

    private record OwnedSequence(TargetColumn column, String name, boolean identity, boolean unsignedType,
                                 boolean shiftedUnsigned, long increment) {
        BigInteger offset() {
            return shiftedUnsigned ? UNSIGNED_OFFSET : BigInteger.ZERO;
        }

        String regclassSql() {
            return "E'" + name.replace("\\", "\\\\").replace("'", "''") + "'::pg_catalog.regclass";
        }
    }

    private record SequencePosition(BigInteger next, BigInteger maximum, long increment) {
    }
}
