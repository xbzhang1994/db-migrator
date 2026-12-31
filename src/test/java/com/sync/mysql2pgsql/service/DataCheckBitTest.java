package com.sync.mysql2pgsql.service;

import com.sync.mysql2pgsql.config.SyncProperties;
import com.sync.mysql2pgsql.dialect.KingbaseTargetDialect;
import com.sync.mysql2pgsql.dialect.PostgreSQLTargetDialect;
import com.sync.mysql2pgsql.dialect.SourceDatabaseDialect;
import com.sync.mysql2pgsql.dialect.TargetDatabaseDialect;
import com.sync.mysql2pgsql.model.ColumnMetadata;
import com.sync.mysql2pgsql.model.TableMetadata;
import com.sync.mysql2pgsql.repository.MetadataRepository;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import javax.sql.DataSource;
import java.math.BigDecimal;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Types;
import java.util.List;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class DataCheckBitTest {
    static Stream<Arguments> bitValues() {
        return Stream.of(
                Arguments.of("kingbase", 1, true, "0x01", false),
                Arguments.of("kingbase", 1, false, "0X00", false),
                Arguments.of("kingbase", 12, new byte[]{0, 5}, "0X0005", false),
                Arguments.of("kingbase", 64, -1L, "0xFFFFFFFFFFFFFFFF", false),
                Arguments.of("kingbase", 8, null, null, false),
                Arguments.of("kingbase", 8, null, "0x00", true),
                Arguments.of("kingbase", 8, 10, "0X0B", true),
                Arguments.of("postgresql", 1, true, "t", false),
                Arguments.of("postgresql", 1, false, "false", false),
                Arguments.of("postgresql", 8, new byte[]{5}, "00000101", false));
    }

    @ParameterizedTest
    @MethodSource("bitValues")
    void repairsOnlyDifferentValues(String type, int width, Object value, String text, boolean different)
            throws SQLException {
        TableMetadata table = TableMetadata.builder().sourceDatabase("src").sourceTable("flags")
                .targetSchema("public").targetTable("flags").hasPrimaryKey(true).primaryKeyColumns(List.of("id"))
                .columns(List.of(ColumnMetadata.builder().columnName("id").dataType("INT").build(),
                        ColumnMetadata.builder().columnName("mask").dataType("BIT").columnSize(width).build()))
                .build();
        SyncProperties properties = new SyncProperties();
        properties.getSource().setType("mysql");
        properties.getTarget().setType(type);
        SourceDatabaseDialect sourceDialect = mock(SourceDatabaseDialect.class);
        when(sourceDialect.buildCheckQuerySql(table)).thenReturn("SELECT * FROM flags ORDER BY id");
        TargetDatabaseDialect targetDialect = "kingbase".equals(type)
                ? new KingbaseTargetDialect() : new PostgreSQLTargetDialect();
        DataSource source = mock(DataSource.class);
        DataSource target = mock(DataSource.class);
        Connection sourceConn = mock(Connection.class);
        Connection targetConn = mock(Connection.class);
        when(source.getConnection()).thenReturn(mock(Connection.class), sourceConn);
        when(target.getConnection()).thenReturn(targetConn);
        Statement sourceQuery = mock(Statement.class);
        Statement targetQuery = mock(Statement.class);
        when(sourceConn.createStatement(ResultSet.TYPE_FORWARD_ONLY, ResultSet.CONCUR_READ_ONLY)).thenReturn(sourceQuery);
        when(targetConn.createStatement()).thenReturn(targetQuery);
        when(singleRow(sourceQuery).getObject("mask")).thenReturn(value);
        when(singleRow(targetQuery).getString("mask")).thenReturn(text);
        PreparedStatement repair = mock(PreparedStatement.class);
        when(targetConn.prepareStatement(anyString())).thenReturn(repair);

        DataCheckService service = new DataCheckService(source, target, properties,
                mock(MetadataRepository.class), sourceDialect, targetDialect, 1);
        DataCheckService.DataCheckResult result = service.checkData(List.of(table));

        assertThat(result.totalDiffsFound).isEqualTo(different ? 1 : 0);
        assertThat(result.totalDiffsFixed).isEqualTo(result.totalDiffsFound);
        verify(sourceDialect).configureCheckStatement(sourceQuery);
        verify(sourceQuery).executeQuery("SELECT * FROM flags ORDER BY id");
        verify(sourceConn, never()).setAutoCommit(false);
        verify(sourceConn, never()).prepareStatement(anyString());
        verify(targetConn).commit();
        if (different) {
            if (value == null) {
                verify(repair).setNull(2, Types.OTHER);
            } else {
                verify(repair).setObject(2, "0x0a", Types.OTHER);
            }
            verify(repair).executeUpdate();
        } else {
            verify(targetConn, never()).prepareStatement(anyString());
        }
    }

    private ResultSet singleRow(Statement query) throws SQLException {
        ResultSet row = mock(ResultSet.class);
        when(query.executeQuery(anyString())).thenReturn(row);
        when(row.next()).thenReturn(true, false);
        when(row.getBigDecimal("id")).thenReturn(BigDecimal.ONE);
        when(row.getObject("id")).thenReturn(1);
        return row;
    }
}
