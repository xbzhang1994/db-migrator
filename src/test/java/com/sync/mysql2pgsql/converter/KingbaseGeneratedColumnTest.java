package com.sync.mysql2pgsql.converter;

import com.sync.mysql2pgsql.model.ColumnMetadata;
import com.sync.mysql2pgsql.model.IndexMetadata;
import com.sync.mysql2pgsql.model.TableMetadata;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.contains;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class KingbaseGeneratedColumnTest {
    private final ColumnMetadata flag = ColumnMetadata.builder().columnName("deleted").dataType("TINYINT").build();
    private final ColumnMetadata value = ColumnMetadata.builder().columnName("name").dataType("VARCHAR").build();
    private final ColumnMetadata generated = ColumnMetadata.builder().columnName("active_key").dataType("TINYINT")
            .nullable(true).generationType("VIRTUAL")
            .generationExpression("(case when (`deleted` = 0) then 1 else NULL end)").build();
    private final TableMetadata table = TableMetadata.builder().targetSchema("sample").targetTable("items")
            .columns(List.of(flag, value, generated)).build();

    @Test
    void virtualIntegerLiteralKeepsNullForInactiveRows() throws SQLException {
        assertEquals("CASE WHEN \"deleted\"::bigint = 0 THEN 1 ELSE NULL END",
                KingbaseColumnAttributes.generationExpression(table, generated, "smallint"));
    }

    @Test
    void replacesVirtualColumnUnderLockAndRestoresBothUniqueConstraints() throws SQLException {
        var target = mock(Connection.class);
        var ddl = stubMigration(target, false);
        KingbaseColumnAttributes.apply(target, List.of(table));

        var order = inOrder(ddl);
        order.verify(ddl).execute("LOCK TABLE \"sample\".\"items\" IN ACCESS EXCLUSIVE MODE");
        order.verify(ddl).executeQuery("SELECT 1 FROM \"sample\".\"items\" LIMIT 1");
        order.verify(ddl).execute("ALTER TABLE \"sample\".\"items\" DROP COLUMN \"active_key\", "
                + "ADD COLUMN \"active_key\" smallint GENERATED ALWAYS AS "
                + "(CASE WHEN \"deleted\"::bigint = 0 THEN 1 ELSE NULL END) STORED");
        order.verify(ddl).execute("ALTER TABLE \"sample\".\"items\" ADD CONSTRAINT \"uq_name\" UNIQUE (name, active_key)");
        order.verify(ddl).execute("ALTER TABLE \"sample\".\"items\" ADD CONSTRAINT \"uq_sort\" UNIQUE (sort_no, active_key)");
    }

    @Test
    void usesMetadataForTableAndBothColumnNamesAndReadsCaseLiterals() throws SQLException {
        table.setTargetSchema("warehouse");
        table.setTargetTable("parcels");
        flag.setColumnName("ShipmentState");
        generated.setColumnName("priority_marker");
        generated.setGenerationExpression("(case when (`shipmentstate` = 7) then -3 else NULL end)");
        var target = mock(Connection.class);
        var ddl = stubMigration(target, false);

        KingbaseColumnAttributes.apply(target, List.of(table));

        verify(ddl).execute("ALTER TABLE \"warehouse\".\"parcels\" DROP COLUMN \"priority_marker\", "
                + "ADD COLUMN \"priority_marker\" smallint GENERATED ALWAYS AS "
                + "(CASE WHEN \"ShipmentState\"::bigint = 7 THEN -3 ELSE NULL END) STORED");
        verify(ddl).execute("ALTER TABLE \"warehouse\".\"parcels\" ADD CONSTRAINT \"uq_name\" UNIQUE (name, priority_marker)");
    }

    @Test
    void refusesToReplaceColumnOnNonEmptyTable() throws SQLException {
        var target = mock(Connection.class);
        var ddl = stubMigration(target, true);
        SQLException error = assertThrows(SQLException.class, () -> KingbaseColumnAttributes.apply(target, List.of(table)));
        assertTrue(error.getMessage().contains("目标表包含数据"));
        verify(ddl, never()).execute(contains("ALTER TABLE"));
    }

    private Statement stubMigration(Connection target, boolean hasRows) throws SQLException {
        var sort = ColumnMetadata.builder().columnName("sort_no").dataType("INT").build();
        String columnName = generated.getColumnName();
        table.setColumns(List.of(flag, value, sort, generated));
        table.setIndexes(List.of(
                IndexMetadata.builder().unique(true).columns(List.of("name", columnName)).build(),
                IndexMetadata.builder().unique(true).columns(List.of("sort_no", columnName)).build()));
        var ddl = mock(Statement.class);
        var state = mock(PreparedStatement.class);
        var dependencies = mock(PreparedStatement.class);
        var column = mock(ResultSet.class);
        var constraints = mock(ResultSet.class);
        var rows = mock(ResultSet.class);
        when(target.createStatement()).thenReturn(ddl);
        when(target.prepareStatement(contains("SELECT a.attgenerated"))).thenReturn(state);
        when(target.prepareStatement(contains("SELECT c.conname"))).thenReturn(dependencies);
        when(state.executeQuery()).thenReturn(column);
        when(column.next()).thenReturn(true);
        when(column.getString(1)).thenReturn("");
        when(column.getString(2)).thenReturn("smallint");
        when(dependencies.executeQuery()).thenReturn(constraints);
        when(constraints.next()).thenReturn(true, true, false);
        when(constraints.getString(1)).thenReturn("uq_name", "uq_sort");
        when(constraints.getString(2)).thenReturn("UNIQUE (name, " + columnName + ")", "UNIQUE (sort_no, " + columnName + ")");
        when(ddl.executeQuery(contains("SELECT 1 FROM"))).thenReturn(rows);
        when(rows.next()).thenReturn(hasRows);
        return ddl;
    }

    @Test
    void existingStoredTextCaseKeepsItsQuotedColumn() throws SQLException {
        generated.setDataType("VARCHAR");
        generated.setGenerationType("STORED");
        generated.setGenerationExpression("(case when (`deleted` = 0) then `name` else NULL end)");
        assertEquals("CASE WHEN \"deleted\"::bigint = 0 THEN \"name\" ELSE NULL END",
                KingbaseColumnAttributes.generationExpression(table, generated, "varchar(100)"));
    }

    @ParameterizedTest
    @ValueSource(strings = {
            "(case when (`name` = 0) then 1 else NULL end)",
            "(case when (`active_key` = 0) then 1 else NULL end)",
            "(case when (`missing` = 0) then 1 else NULL end)",
            "(case when (`deleted` = 0) then 9223372036854775808 else NULL end)",
            "(case when (`deleted` = 0) then 1 else 0 end)",
            "(case when (`deleted` = 0) then 1 else NULL end); SELECT 1"
    })
    void refusesUnsafeOrUnsupportedCases(String expression) {
        generated.setGenerationExpression(expression);
        SQLException error = assertThrows(SQLException.class,
                () -> KingbaseColumnAttributes.generationExpression(table, generated, "smallint"));
        assertTrue(error.getMessage().contains("sample.items.active_key"));
    }
}
