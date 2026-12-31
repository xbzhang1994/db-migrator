package com.sync.mysql2pgsql.converter;

import com.sync.mysql2pgsql.config.SyncProperties;
import com.sync.mysql2pgsql.model.ColumnMetadata;
import com.sync.mysql2pgsql.model.TableMetadata;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.boot.test.system.OutputCaptureExtension;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.contains;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class KingbaseColumnCollationsTest {
    private final Connection target = mock(Connection.class);
    private final Statement statement = mock(Statement.class);
    private final PreparedStatement lookup = mock(PreparedStatement.class);
    private final MySQL2KingbaseConverter converter = new MySQL2KingbaseConverter(new SyncProperties());

    @BeforeEach
    void stubStrictTarget() throws SQLException {
        when(target.createStatement()).thenReturn(statement);
        ResultSet mode = mock(ResultSet.class);
        when(statement.executeQuery("SHOW database_mode")).thenReturn(mode);
        when(mode.next()).thenReturn(true);
        when(mode.getString(1)).thenReturn("mysql");
        ResultSet database = mock(ResultSet.class);
        when(statement.executeQuery(contains("pg_catalog.pg_database"))).thenReturn(database);
        when(database.next()).thenReturn(true);
        when(database.getString(1)).thenReturn("UTF8");
        when(database.getString(2)).thenReturn("utf8_general_ci");
        when(target.prepareStatement(contains("pg_catalog.format_type"))).thenReturn(lookup);
    }

    @Test
    void fullSyncLocksAndOnlyRestoresBinaryColumnsThenChecksAgain() throws SQLException {
        var before = textColumn(false);
        var locked = textColumn(false);
        var restored = textColumn(true);
        when(lookup.executeQuery()).thenReturn(before, locked, restored);

        KingbaseColumnCollations.applyBinaryColumns(target, tables("utf8mb4_bin"));

        var order = inOrder(statement, lookup);
        order.verify(lookup).executeQuery();
        order.verify(statement).execute("LOCK TABLE \"demo\".\"items\" IN ACCESS EXCLUSIVE MODE");
        order.verify(lookup).executeQuery();
        order.verify(statement).execute("ALTER TABLE \"demo\".\"items\" ALTER COLUMN \"code\" "
                + "TYPE character varying(32) COLLATE pg_catalog.utf8_bin");
        order.verify(lookup).executeQuery();
    }

    @Test
    void incrementalChecksRejectMissingBinaryCollationBeforeAnyWrite() throws SQLException {
        var current = textColumn(false);
        when(lookup.executeQuery()).thenReturn(current);
        assertThatThrownBy(() -> converter.validateExistingTables(target, tables("UTF8_BIN")))
                .isInstanceOf(SQLException.class).hasMessageContainingAll("utf8_bin", "items", "code");
        verify(statement, never()).execute(anyString());
    }

    @Test
    void strictModeDoesNotAssumeMissingTextMetadataIsCaseInsensitive() throws SQLException {
        assertThatThrownBy(() -> converter.validateExistingTables(target, tables(null)))
                .isInstanceOf(SQLException.class).hasMessageContaining("demo.items.code");
        verify(statement, never()).execute(anyString());
    }

    @Test
    void existingBinaryCollationIsKept() throws SQLException {
        var current = textColumn(true);
        when(lookup.executeQuery()).thenReturn(current);
        KingbaseColumnCollations.applyBinaryColumns(target, tables("utf8mb4_bin"));
        verify(statement, never()).execute(anyString());
    }

    @Test
    @ExtendWith(OutputCaptureExtension.class)
    void resolvesInheritedCollationBeforeComparingAndKeepsExplicitDifferences(CapturedOutput output)
            throws SQLException {
        var query = mock(PreparedStatement.class);
        var rows = mock(ResultSet.class);
        when(target.prepareStatement(contains("to_jsonb(d)->>'daticulocale'"))).thenReturn(query);
        when(query.executeQuery()).thenReturn(rows);
        when(rows.next()).thenReturn(true, true, false);
        when(rows.getString(1)).thenReturn("demo");
        when(rows.getString(2)).thenReturn("items");
        when(rows.getString(3)).thenReturn("code", "title");
        when(rows.getString(4)).thenReturn("default", "utf8_bin");
        when(rows.getString(5)).thenReturn("utf8_general_ci");

        converter.validateExistingTables(target, tables("UTF8_GENERAL_CI"));

        assertThat(output.getAll()).contains("1 列", "utf8_general_ci → utf8_bin", "demo.items.title")
                .doesNotContain("demo.items.code", "default (utf8_general_ci)");
        verify(statement, never()).execute(anyString());
    }

    private static List<TableMetadata> tables(String rule) {
        var code = ColumnMetadata.builder().columnName("code").dataType("VARCHAR").collationName(rule).build();
        var title = ColumnMetadata.builder().columnName("title").dataType("VARCHAR").collationName("utf8_general_ci").build();
        return List.of(TableMetadata.builder().sourceDatabase("demo").sourceTable("items")
                .targetSchema("demo").targetTable("items").columns(List.of(code, title)).build());
    }

    private static ResultSet textColumn(boolean binary) throws SQLException {
        ResultSet rows = mock(ResultSet.class);
        when(rows.next()).thenReturn(true, false);
        when(rows.getString(1)).thenReturn("code");
        when(rows.getString(2)).thenReturn("character varying(32)");
        when(rows.getString(3)).thenReturn(binary ? "utf8_bin" : "default");
        when(rows.getBoolean(4)).thenReturn(binary);
        return rows;
    }
}
