package com.sync.mysql2pgsql.converter;

import com.sync.mysql2pgsql.config.SyncProperties;
import com.sync.mysql2pgsql.model.ColumnMetadata;
import com.sync.mysql2pgsql.model.TableMetadata;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.boot.test.system.OutputCaptureExtension;

import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.contains;
import static org.mockito.ArgumentMatchers.startsWith;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class KingbaseSchemaTest {
    private final MySQL2KingbaseConverter converter;
    private final Connection target = mock(Connection.class);
    private final Statement modeQuery = mock(Statement.class);

    KingbaseSchemaTest() {
        SyncProperties properties = new SyncProperties();
        properties.getKingbase().setRequireUtf8GeneralCi(false);
        converter = new MySQL2KingbaseConverter(properties);
    }

    @BeforeEach
    void stubMysqlMode() throws SQLException {
        var mode = mock(ResultSet.class);
        when(target.createStatement()).thenReturn(modeQuery);
        when(modeQuery.executeQuery("SHOW database_mode")).thenReturn(mode);
        when(mode.next()).thenReturn(true);
        when(mode.getString(1)).thenReturn("mysql");
    }

    @Test
    void relaxedCollationCheckStillRejectsOtherDatabaseModesBeforeIncrementalWrites() throws SQLException {
        when(modeQuery.executeQuery("SHOW database_mode").getString(1)).thenReturn("pg");
        assertThatThrownBy(() -> converter.validateExistingTables(target, floatTable("double")))
                .isInstanceOf(SQLException.class).hasMessageContaining("MySQL 兼容模式");
        verify(target, never()).getMetaData();
        verify(target, never()).prepareStatement(anyString());
    }

    @ParameterizedTest
    @CsvSource({"TINYINT,bit", "TINYINT,bool", "TINYINT UNSIGNED,boolean", "TINYINT UNSIGNED,int1", "TINYINT,uint1"})
    void rejectsIncompatibleIntegersBeforeIncrementalWrites(String sourceType, String targetType) throws SQLException {
        var tables = table(ColumnMetadata.builder().columnName("state").dataType(sourceType).build());
        stubTargetColumn(targetType);

        assertThatThrownBy(() -> converter.validateExistingTables(target, tables))
                .isInstanceOf(SQLException.class).hasMessageContainingAll("demo.items.state", sourceType, targetType);
        verify(modeQuery, never()).execute(anyString());
    }

    @ParameterizedTest
    @CsvSource({"TINYINT,int1", "TINYINT UNSIGNED,uint1", "TINYINT UNSIGNED,int2", "TINYINT,smallint", "BIT,bit"})
    void acceptsCompatibleIntegersAndRealBitFields(String sourceType, String targetType) throws SQLException {
        stubTargetColumn(targetType);
        converter.validateExistingTables(target, table(ColumnMetadata.builder().columnName("state").dataType(sourceType).build()));
    }

    @Test
    void rejectsExistingBooleanInFullProvisioningBeforeDdlTransaction() throws SQLException {
        var tables = table(ColumnMetadata.builder().columnName("state").dataType("TINYINT").build());
        PreparedStatement lookup = mock(PreparedStatement.class);
        when(target.prepareStatement(contains("information_schema.tables"))).thenReturn(lookup);
        ResultSet existing = mock(ResultSet.class);
        when(lookup.executeQuery()).thenReturn(existing);
        when(existing.next()).thenReturn(true, false);
        when(existing.getString(1)).thenReturn("items");
        stubTargetColumn("boolean");

        assertThatThrownBy(() -> converter.provisionTables(mock(Connection.class), target, tables))
                .isInstanceOf(SQLException.class).hasMessageContainingAll("demo.items.state", "TINYINT", "boolean");
        verify(target, never()).setAutoCommit(false);
    }

    @Test
    @ExtendWith(OutputCaptureExtension.class)
    void warnsAboutDifferentCollationsWithoutChangingThem(CapturedOutput output) throws SQLException {
        var tables = table(ColumnMetadata.builder().columnName("title").dataType("VARCHAR")
                .collationName("utf8mb4_general_ci").build());
        PreparedStatement query = mock(PreparedStatement.class);
        when(target.prepareStatement(contains("pg_catalog.pg_collation"))).thenReturn(query);
        ResultSet rows = mock(ResultSet.class);
        when(query.executeQuery()).thenReturn(rows);
        when(rows.next()).thenReturn(true, true, false);
        when(rows.getString(1)).thenReturn("demo");
        when(rows.getString(2)).thenReturn("ignored", "items");
        when(rows.getString(3)).thenReturn("title");
        when(rows.getString(4)).thenReturn("default");
        when(rows.getString(5)).thenReturn("C");

        converter.validateExistingTables(target, tables);

        assertThat(output.getAll()).contains("1 列", "utf8mb4_general_ci → default (C)", "demo.items.title");
        verify(modeQuery, never()).execute(anyString());
    }

    @ParameterizedTest
    @CsvSource({"'double(10,2)',float8,'BETWEEN ''-99999999.99''::float8 AND ''99999999.99''::float8'",
            "'double(10,2) unsigned',float8,'BETWEEN ''0''::float8 AND ''99999999.99''::float8'",
            "'float(10,2)',float4,'< ''100000000''::float8'"})
    void restoresScaledColumnsUnderLockAndIsIdempotent(String declaration, String resultType, String bounds)
            throws SQLException {
        var tables = floatTable(declaration);
        var initial = columnState("float8", -1, false);
        var ready = columnState(resultType, (10 << 16 | 2) + 4, true);
        stubFloatState(initial, initial, ready);
        Statement ddl = mock(Statement.class);
        when(target.createStatement()).thenReturn(ddl, modeQuery);
        when(ddl.executeQuery(anyString())).thenReturn(mock(ResultSet.class));

        KingbaseFloatColumns.apply(target, tables);
        KingbaseFloatColumns.apply(target, tables);
        converter.validateExistingTables(target, tables);

        var order = inOrder(ddl);
        order.verify(ddl).execute("LOCK TABLE \"demo\".\"items\" IN ACCESS EXCLUSIVE MODE");
        order.verify(ddl).executeQuery(contains("IS DISTINCT FROM CAST("));
        String sqlType = resultType.equals("float8") ? "DOUBLE(10,2)" : "FLOAT(10,2)";
        order.verify(ddl).execute(contains("ALTER COLUMN \"top\" TYPE " + sqlType));
        verify(ddl).execute(contains("ADD CONSTRAINT \"chk_mysql_float_"));
        verify(ddl).execute(contains(bounds));
        verify(modeQuery).executeQuery("SHOW database_mode");
    }

    @Test
    void stopsBeforeChangingHistoricalValues() throws SQLException {
        stubFloatState(columnState("float8", -1, false));
        Statement ddl = mock(Statement.class);
        when(target.createStatement()).thenReturn(ddl);
        ResultSet nonConforming = mock(ResultSet.class);
        when(ddl.executeQuery(anyString())).thenReturn(nonConforming);
        when(nonConforming.next()).thenReturn(true);

        assertThatThrownBy(() -> KingbaseFloatColumns.apply(target, floatTable("double(10,2)")))
                .isInstanceOf(SQLException.class).hasMessageContaining("恢复精度会改变已有值");
        verify(ddl, never()).execute(startsWith("ALTER TABLE"));
    }

    @Test
    void incrementalChecksRequireBothScaleAndRangeConstraint() throws SQLException {
        var tables = floatTable("double(10,2)");
        stubFloatState(columnState("float8", -1, true), columnState("float8", (10 << 16 | 2) + 4, false));
        for (int i = 0; i < 2; i++) {
            assertThatThrownBy(() -> converter.validateExistingTables(target, tables))
                    .isInstanceOf(SQLException.class).hasMessageContainingAll("demo", "items", "top", "DOUBLE(10,2)");
        }
        verify(modeQuery, never()).execute(anyString());
    }

    @Test
    void distinguishesUnscaledFloatsFromUnavailableSourceMetadata() throws SQLException {
        converter.validateExistingTables(target, floatTable("double"));
        assertThatThrownBy(() -> converter.validateExistingTables(target, floatTable(null)))
                .isInstanceOf(SQLException.class).hasMessageContainingAll("COLUMN_TYPE", "demo.items.top");
        verify(target, never()).prepareStatement(anyString());
    }

    @Test
    void restoresAndChecksMissingPrimaryKeyOnlyOnNewEmptyTables() throws SQLException {
        var table = keyedTable();
        var source = sourceWithPrimaryKey();
        var metadata = target.getMetaData();
        var restored = primaryKey("state");
        when(metadata.getPrimaryKeys(null, "demo", "items"))
                .thenReturn(mock(ResultSet.class), mock(ResultSet.class), restored);

        MySQLSchemaSupport.verifyTable(source, metadata, table, true);

        var order = inOrder(metadata, modeQuery, source);
        order.verify(metadata).getPrimaryKeys(null, "demo", "items");
        order.verify(modeQuery).execute("LOCK TABLE \"demo\".\"items\" IN ACCESS EXCLUSIVE MODE");
        order.verify(metadata).getPrimaryKeys(null, "demo", "items");
        order.verify(modeQuery).executeQuery("SELECT 1 FROM \"demo\".\"items\" LIMIT 1");
        order.verify(modeQuery).execute("ALTER TABLE \"demo\".\"items\" ADD PRIMARY KEY (\"state\")");
        order.verify(metadata).getPrimaryKeys(null, "demo", "items");
        order.verify(source).getImportedKeys("demo", null, "items");
    }

    @Test
    void stillRejectsMissingForeignKeyAfterRestoringPrimaryKey() throws SQLException {
        var table = keyedTable();
        var source = sourceWithPrimaryKey();
        var metadata = target.getMetaData();
        var restored = primaryKey("state");
        when(metadata.getPrimaryKeys(null, "demo", "items"))
                .thenReturn(mock(ResultSet.class), mock(ResultSet.class), restored);
        when(source.getImportedKeys("demo", null, "items").next()).thenReturn(true, false);
        when(metadata.getImportedKeys(null, "demo", "items")).thenReturn(mock(ResultSet.class));

        assertThatThrownBy(() -> MySQLSchemaSupport.verifyTable(source, metadata, table, true))
                .isInstanceOf(SQLException.class).hasMessageContaining("目标表缺少源表外键");
        verify(modeQuery).execute(contains("ADD PRIMARY KEY"));
    }

    @Test
    void refusesToChangeAKeyAddedWhileWaitingForLock() throws SQLException {
        var table = keyedTable();
        var source = sourceWithPrimaryKey();
        var changed = primaryKey("other");
        when(target.getMetaData().getPrimaryKeys(null, "demo", "items"))
                .thenReturn(mock(ResultSet.class), changed);
        assertThatThrownBy(() -> MySQLSchemaSupport.verifyTable(source, target.getMetaData(), table, true))
                .isInstanceOf(SQLException.class).hasMessageContaining("主键已变更");
        verify(modeQuery, never()).execute(contains("ADD PRIMARY KEY"));
    }

    @Test
    void rejectsDifferentKeyEvenOnNewTable() throws SQLException {
        var table = keyedTable();
        var existing = primaryKey("other");
        when(target.getMetaData().getPrimaryKeys(null, "demo", "items")).thenReturn(existing);
        assertThatThrownBy(() -> MySQLSchemaSupport.verifyTable(mock(DatabaseMetaData.class),
                target.getMetaData(), table, true)).isInstanceOf(SQLException.class).hasMessageContaining("主键");
        verify(modeQuery, never()).execute(anyString());
    }

    @Test
    void requiresMatchingPrimaryKeyAfterRepair() throws SQLException {
        var table = keyedTable();
        var source = sourceWithPrimaryKey();
        assertThatThrownBy(() -> MySQLSchemaSupport.verifyTable(source, target.getMetaData(), table, true))
                .isInstanceOf(SQLException.class).hasMessageContaining("主键与 MySQL 源定义不一致");
        verify(modeQuery).execute(contains("ADD PRIMARY KEY"));
    }

    @Test
    void neverModifiesExistingTableWithoutPrimaryKey() throws SQLException {
        var table = keyedTable();
        assertThatThrownBy(() -> MySQLSchemaSupport.verifyTable(mock(DatabaseMetaData.class),
                target.getMetaData(), table, false)).isInstanceOf(SQLException.class).hasMessageContaining("主键");
        verify(modeQuery, never()).execute(anyString());
    }

    @Test
    void refusesToAddPrimaryKeyAfterConcurrentInsert() throws SQLException {
        var table = keyedTable();
        var source = sourceWithPrimaryKey();
        when(modeQuery.executeQuery("SELECT 1 FROM \"demo\".\"items\" LIMIT 1").next()).thenReturn(true);
        assertThatThrownBy(() -> MySQLSchemaSupport.verifyTable(source, target.getMetaData(), table, true))
                .isInstanceOf(SQLException.class).hasMessageContaining("已有数据");
        verify(modeQuery, never()).execute(contains("ADD PRIMARY KEY"));
    }

    @ParameterizedTest
    @CsvSource({"BTREE, A, 6", "HASH, A,", "BTREE, D,", "BTREE, ,"})
    void rejectsUnconfirmedPrimaryKeyDefinitions(String type, String direction, Integer prefix) throws SQLException {
        var table = keyedTable();
        var source = sourceWithPrimaryKey(type, direction, prefix);
        assertThatThrownBy(() -> MySQLSchemaSupport.verifyTable(source, target.getMetaData(), table, true))
                .isInstanceOf(SQLException.class).hasMessageContaining("不支持自动补建");
        verify(modeQuery, never()).execute(anyString());
    }

    private static ResultSet primaryKey(String column) throws SQLException {
        var result = mock(ResultSet.class);
        when(result.next()).thenReturn(true, false);
        when(result.getShort("KEY_SEQ")).thenReturn((short) 1);
        when(result.getString("COLUMN_NAME")).thenReturn(column);
        return result;
    }

    private TableMetadata keyedTable() throws SQLException {
        stubTargetColumn("varchar");
        when(target.getMetaData().getConnection()).thenReturn(target);
        when(modeQuery.executeQuery(contains("SELECT 1 FROM"))).thenReturn(mock(ResultSet.class));
        var table = table(ColumnMetadata.builder().columnName("state").dataType("VARCHAR").build()).getFirst();
        table.setPrimaryKeyColumns(List.of("state"));
        return table;
    }

    private DatabaseMetaData sourceWithPrimaryKey() throws SQLException {
        return sourceWithPrimaryKey("BTREE", "A", null);
    }

    private DatabaseMetaData sourceWithPrimaryKey(String type, String direction, Integer prefix) throws SQLException {
        var metadata = mock(DatabaseMetaData.class);
        var source = mock(Connection.class);
        var statement = mock(PreparedStatement.class);
        var rows = mock(ResultSet.class);
        when(metadata.getConnection()).thenReturn(source);
        when(metadata.getImportedKeys("demo", null, "items")).thenReturn(mock(ResultSet.class));
        when(source.prepareStatement(contains("information_schema.statistics"))).thenReturn(statement);
        when(statement.executeQuery()).thenReturn(rows);
        when(rows.next()).thenReturn(true, false);
        when(rows.getString("COLUMN_NAME")).thenReturn("state");
        when(rows.getString("COLLATION")).thenReturn(direction);
        when(rows.getObject("SUB_PART")).thenReturn(prefix);
        when(rows.getString("INDEX_TYPE")).thenReturn(type);
        return metadata;
    }

    private void stubTargetColumn(String type) throws SQLException {
        DatabaseMetaData metadata = mock(DatabaseMetaData.class);
        when(target.getMetaData()).thenReturn(metadata);
        when(metadata.getSearchStringEscape()).thenReturn("\\");
        ResultSet columns = mock(ResultSet.class);
        when(metadata.getColumns(null, "demo", "items", "%")).thenReturn(columns);
        when(columns.next()).thenReturn(true, false);
        when(columns.getString("COLUMN_NAME")).thenReturn("state");
        when(columns.getString("TYPE_NAME")).thenReturn(type);
        when(metadata.getPrimaryKeys(null, "demo", "items")).thenReturn(mock(ResultSet.class));
    }

    private void stubFloatState(ResultSet first, ResultSet... next) throws SQLException {
        var query = mock(PreparedStatement.class);
        when(target.prepareStatement(contains("pg_catalog.pg_constraint"))).thenReturn(query);
        when(query.executeQuery()).thenReturn(first, next);
    }

    private static ResultSet columnState(String type, int modifier, boolean constraint) throws SQLException {
        var state = mock(ResultSet.class);
        when(state.next()).thenReturn(true);
        when(state.getString(1)).thenReturn(type);
        when(state.getInt(2)).thenReturn(modifier);
        when(state.getBoolean(3)).thenReturn(constraint);
        return state;
    }

    private static List<TableMetadata> floatTable(String type) {
        return table(ColumnMetadata.builder().columnName("top")
                .dataType(type != null && type.startsWith("float") ? "FLOAT" : "DOUBLE").declaredType(type).build());
    }

    private static List<TableMetadata> table(ColumnMetadata column) {
        return List.of(TableMetadata.builder().sourceDatabase("demo").sourceTable("items")
                .targetSchema("demo").targetTable("items").columns(List.of(column)).build());
    }
}
