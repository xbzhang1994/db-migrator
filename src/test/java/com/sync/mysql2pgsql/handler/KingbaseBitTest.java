package com.sync.mysql2pgsql.handler;

import com.sync.mysql2pgsql.model.ColumnMetadata;
import com.sync.mysql2pgsql.model.TableMetadata;
import org.junit.jupiter.api.Test;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Types;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class KingbaseBitTest {
    private final TableMetadata table = TableMetadata.builder()
            .targetSchema("public").targetTable("flags")
            .hasPrimaryKey(true).primaryKeyColumns(List.of("mask"))
            .columns(List.of(bit("enabled", 1), bit("disabled", 1), bit("mask", 12),
                    bit("wide", 64), bit("optional", 8)))
            .build();

    private static ColumnMetadata bit(String name, int width) {
        return ColumnMetadata.builder().columnName(name).dataType("BIT").columnSize(width).build();
    }

    @Test
    void bindsWholeHexBytesForBatchInsertAndKeyLookup() throws SQLException {
        KingbaseWriteHandler handler = new KingbaseWriteHandler();
        Connection connection = mock(Connection.class);
        PreparedStatement insert = mock(PreparedStatement.class);
        when(connection.prepareStatement(anyString())).thenReturn(insert);
        when(insert.executeBatch()).thenReturn(new int[]{1});
        ResultSet row = mock(ResultSet.class);
        when(row.next()).thenReturn(true, false);
        when(row.getObject("enabled")).thenReturn(true);
        when(row.getObject("disabled")).thenReturn(false);
        when(row.getObject("mask")).thenReturn(new byte[]{0x0a, (byte) 0xbc});
        when(row.getObject("wide")).thenReturn(Long.MIN_VALUE);

        assertThat(handler.executeBatchInsert(connection, table, row, 10)).isEqualTo(1);
        verify(insert).setObject(1, "0x01", Types.OTHER);
        verify(insert).setObject(2, "0x00", Types.OTHER);
        verify(insert).setObject(3, "0x0abc", Types.OTHER);
        verify(insert).setObject(4, "0x8000000000000000", Types.OTHER);
        verify(insert).setNull(5, Types.OTHER);

        PreparedStatement lookup = mock(PreparedStatement.class);
        handler.bindPrimaryKey(lookup, table, row);
        verify(lookup).setObject(1, "0x0abc", Types.OTHER);
    }

    @Test
    void keepsPostgresBitStringsPaddedToColumnWidth() throws SQLException {
        Connection connection = mock(Connection.class);
        PreparedStatement upsert = mock(PreparedStatement.class);
        when(connection.prepareStatement(anyString())).thenReturn(upsert);
        ResultSet row = mock(ResultSet.class);
        when(row.getObject("enabled")).thenReturn(true);
        when(row.getObject("disabled")).thenReturn(false);
        when(row.getObject("mask")).thenReturn(new byte[]{0, 5});
        when(row.getObject("wide")).thenReturn(-1L);

        new PostgreSQLKdtsWriteHandler().executeUpsert(connection, table, row);
        verify(upsert).setObject(1, "1", Types.OTHER);
        verify(upsert).setObject(2, "0", Types.OTHER);
        verify(upsert).setObject(3, "000000000101", Types.OTHER);
        verify(upsert).setObject(4, "1".repeat(64), Types.OTHER);
        verify(upsert).setNull(5, Types.OTHER);
    }
}
