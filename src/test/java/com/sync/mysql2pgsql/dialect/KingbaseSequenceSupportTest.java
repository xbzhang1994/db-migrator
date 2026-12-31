package com.sync.mysql2pgsql.dialect;

import com.sync.mysql2pgsql.model.TableMetadata;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

import java.sql.Array;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class KingbaseSequenceSupportTest {
    @Test
    void distinctDoesNotCompareKingbaseInt16Directly() throws SQLException {
        Connection target = mock(Connection.class);
        PreparedStatement query = mock(PreparedStatement.class);
        when(target.createArrayOf(eq("text"), any(Object[].class))).thenReturn(mock(Array.class));
        when(target.prepareStatement(anyString())).thenReturn(query);
        when(query.executeQuery()).thenReturn(mock(ResultSet.class));

        var table = TableMetadata.builder().targetSchema("demo").targetTable("orders").build();
        new KingbaseTargetDialect().adjustOwnedSequences(target, List.of(table));

        var sql = ArgumentCaptor.forClass(String.class);
        verify(target).prepareStatement(sql.capture());
        assertThat(sql.getValue()).contains("SELECT DISTINCT", "seq_options.seqincrement::text", "seq_options.seqmin::text");
    }
}
