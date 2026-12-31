package com.sync.mysql2pgsql.service;

import com.sync.mysql2pgsql.config.SyncProperties;
import com.sync.mysql2pgsql.dialect.KingbaseTargetDialect;
import com.sync.mysql2pgsql.dialect.MySQLSourceDialect;
import com.sync.mysql2pgsql.dialect.PostgreSQLTargetDialect;
import com.sync.mysql2pgsql.model.ColumnMetadata;
import com.sync.mysql2pgsql.model.TableMetadata;
import com.sync.mysql2pgsql.repository.MetadataRepository;
import com.zaxxer.hikari.HikariDataSource;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.NullSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.InOrder;

import javax.sql.DataSource;
import java.math.BigDecimal;
import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.List;
import java.util.function.Consumer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

class DataCheckPagingTest {
    private static final BigDecimal LOW = new BigDecimal("1103537");
    private static final BigDecimal HIGH = new BigDecimal("18446744073709551613");
    private final HikariDataSource source = mock(HikariDataSource.class);
    private final DataSource target = mock(DataSource.class);
    private final Connection reader = mock(Connection.class);
    private final Connection writer = mock(Connection.class);
    private final PreparedStatement first = mock(PreparedStatement.class);
    private final PreparedStatement next = mock(PreparedStatement.class);
    private final Statement targetQuery = mock(Statement.class);
    private final MetadataRepository metadata = mock(MetadataRepository.class);
    private final Consumer<TableMetadata> started = mock();
    private final Consumer<TableMetadata> checked = mock();
    private final SyncProperties settings = new SyncProperties();
    private final MySQLSourceDialect dialect = new MySQLSourceDialect();
    private final TableMetadata table = TableMetadata.builder().sourceDatabase("src").sourceTable("items")
            .targetSchema("dst").targetTable("items").hasPrimaryKey(true).primaryKeyColumns(List.of("id"))
            .columns(List.of(ColumnMetadata.builder().columnName("id").dataType("BIGINT UNSIGNED").build()))
            .build();
    private DataCheckService service;

    @BeforeEach
    void prepare() throws SQLException {
        settings.getSettings().setCheckBatchSize(2);
        settings.getSource().setType("mysql");
        settings.getTarget().setType("kingbase");
        Connection catalog = mock(Connection.class);
        DatabaseMetaData db = mock(DatabaseMetaData.class);
        when(catalog.getMetaData()).thenReturn(db);
        when(db.getImportedKeys("src", null, "items")).thenReturn(mock(ResultSet.class));
        when(source.getConnection()).thenReturn(catalog, reader);
        when(target.getConnection()).thenReturn(writer);
        when(reader.prepareStatement(dialect.buildKeysetQuerySql(table, true))).thenReturn(first);
        when(reader.prepareStatement(dialect.buildKeysetQuerySql(table, false))).thenReturn(next);
        when(writer.createStatement()).thenReturn(targetQuery);
        ResultSet firstPage = rows(LOW, HIGH);
        ResultSet destination = rows(LOW, HIGH);
        when(first.executeQuery()).thenReturn(firstPage);
        when(targetQuery.executeQuery(anyString())).thenReturn(destination);
        service = new DataCheckService(source, target, settings, metadata, dialect, new KingbaseTargetDialect(), 1);
    }

    @ParameterizedTest
    @ValueSource(strings = {"kingbase", "postgresql"})
    void continuesWithUnsignedKeyAndKeepsOneSnapshotAndTargetCursor(String targetType) throws SQLException {
        if ("postgresql".equals(targetType)) {
            settings.getTarget().setType(targetType);
            service = new DataCheckService(source, target, settings, metadata, dialect, new PostgreSQLTargetDialect(), 1);
        }
        BigDecimal last = HIGH.add(BigDecimal.TWO);
        ResultSet destination = rows(LOW, HIGH, last);
        ResultSet tail = rows(last);
        when(targetQuery.executeQuery(anyString())).thenReturn(destination);
        when(next.executeQuery()).thenReturn(tail);

        var result = service.checkData(List.of(table, new TableMetadata()), started, checked);

        assertThat(result.totalDiffsFound).isZero();
        InOrder order = inOrder(started, reader, first, next, tail, writer, metadata, checked);
        order.verify(started).accept(table);
        order.verify(reader).setTransactionIsolation(Connection.TRANSACTION_REPEATABLE_READ);
        order.verify(reader).setAutoCommit(false);
        order.verify(first).setInt(1, 2);
        order.verify(first).executeQuery();
        order.verify(first).close();
        order.verify(next).setInt(2, 2);
        order.verify(next).setBigDecimal(1, HIGH);
        order.verify(next).executeQuery();
        order.verify(tail).close();
        order.verify(next).close();
        order.verify(reader).rollback();
        order.verify(writer).commit();
        order.verify(metadata).updateLastCheckTime("src", "items");
        order.verify(checked).accept(table);
        verify(source, times(2)).getConnection();
        verify(reader, never()).commit();
        verify(reader, never()).setAutoCommit(true);
        verify(targetQuery).executeQuery(anyString());
        verify(targetQuery).setFetchSize(2);
        verify(destination, times(4)).next();
        verify(source, never()).evictConnection(reader);
    }

    @Test
    void reusesPageStatementAndFinishesOnEmptyPageAtExactBoundary() throws SQLException {
        BigDecimal middle = HIGH.add(BigDecimal.ONE);
        BigDecimal last = middle.add(BigDecimal.ONE);
        ResultSet second = rows(middle, last);
        ResultSet empty = rows();
        ResultSet destination = rows(LOW, HIGH, middle, last);
        when(next.executeQuery()).thenReturn(second, empty);
        when(targetQuery.executeQuery(anyString())).thenReturn(destination);

        assertThat(service.checkData(List.of(table)).totalDiffsFound).isZero();

        InOrder order = inOrder(next, second, empty);
        order.verify(next).setBigDecimal(1, HIGH);
        order.verify(next).executeQuery();
        order.verify(second).close();
        order.verify(next).setBigDecimal(1, last);
        order.verify(next).executeQuery();
        order.verify(empty).close();
        verify(writer).commit();
    }

    @Test
    void emptyFirstPageDoesNotOpenAnotherStatement() throws SQLException {
        ResultSet empty = rows();
        when(first.executeQuery()).thenReturn(empty);

        assertThat(service.checkData(List.of(table)).totalDiffsFound).isZero();

        verify(reader, times(1)).prepareStatement(anyString());
        verify(empty).close();
        verify(reader).rollback();
        verify(writer).commit();
    }

    @Test
    void leavesUnmatchedTargetRowForNextPageAndRepairsOnlyMissingKey() throws SQLException {
        BigDecimal last = HIGH.add(BigDecimal.ONE);
        ResultSet destination = rows(LOW, last);
        ResultSet tail = rows(last);
        PreparedStatement repair = mock(PreparedStatement.class);
        when(targetQuery.executeQuery(anyString())).thenReturn(destination);
        when(next.executeQuery()).thenReturn(tail);
        when(writer.prepareStatement(anyString())).thenReturn(repair);

        var result = service.checkData(List.of(table));

        assertThat(result.totalDiffsFound).isOne();
        assertThat(result.totalDiffsFixed).isOne();
        verify(repair).setBigDecimal(1, HIGH);
        verify(repair).executeUpdate();
        verify(writer).commit();
    }

    @ParameterizedTest
    @NullSource
    @ValueSource(strings = {"189515", "18446744073709551613"})
    void rejectsInvalidSourceKeyAcrossPagesBeforeRepair(String invalidKey) throws SQLException {
        ResultSet tail = rows(invalidKey == null ? null : new BigDecimal(invalidKey));
        when(next.executeQuery()).thenReturn(tail);

        assertInvalidKey();

        verify(writer, never()).prepareStatement(anyString());
        verify(tail).close();
    }

    @ParameterizedTest
    @NullSource
    @ValueSource(strings = {"189515", "1103537"})
    void rejectsInvalidSourceKeyWithinPageAndRollsBackEarlierRepair(String invalidKey) throws SQLException {
        ResultSet page = rows(LOW, invalidKey == null ? null : new BigDecimal(invalidKey));
        ResultSet empty = rows();
        PreparedStatement repair = mock(PreparedStatement.class);
        when(writer.prepareStatement(anyString())).thenReturn(repair);
        when(first.executeQuery()).thenReturn(page);
        when(targetQuery.executeQuery(anyString())).thenReturn(empty);

        assertInvalidKey();

        verify(repair).executeUpdate();
        verifyNoInteractions(next);
    }

    private void assertInvalidKey() throws SQLException {
        assertThatThrownBy(() -> service.checkData(List.of(table), started, checked))
                .hasRootCauseMessage("核对源表 src.items 时主键 id 为空或未严格递增，停止本表修复");
        verify(reader).rollback();
        verify(writer).rollback();
        verify(writer, never()).commit();
        verify(source).evictConnection(reader);
        verify(metadata, never()).updateLastCheckTime("src", "items");
        verify(started).accept(table);
        verifyNoInteractions(checked);
    }

    @Test
    void evictsReaderBeforeReturningItToPoolAfterDecoderFailure() throws SQLException {
        when(next.executeQuery()).thenThrow(new NumberFormatException("bad row"));

        assertThatThrownBy(() -> service.checkData(List.of(table))).hasRootCauseMessage("bad row");

        InOrder order = inOrder(next, reader, source);
        order.verify(next).close();
        order.verify(reader).rollback();
        order.verify(source).evictConnection(reader);
        order.verify(reader).close();
        verify(writer).rollback();
        verify(writer, never()).commit();
    }

    @Test
    void keepsOriginalSqlErrorWhenCleanupFails() throws SQLException {
        SQLException readFailure = new SQLException("failed to read next page");
        SQLException cleanupFailure = new SQLException("failed to end snapshot");
        when(next.executeQuery()).thenThrow(readFailure);
        doThrow(cleanupFailure).when(reader).rollback();

        assertThatThrownBy(() -> service.checkData(List.of(table))).hasRootCause(readFailure);

        assertThat(readFailure.getSuppressed()).containsExactly(cleanupFailure);
        verify(source).evictConnection(reader);
        verify(writer).rollback();
        verify(writer, never()).commit();
    }

    @Test
    void failureToEndSnapshotEvictsReaderWithoutRetryOrCommit() throws SQLException {
        ResultSet empty = rows();
        when(next.executeQuery()).thenReturn(empty);
        SQLException failure = new SQLException("failed to end snapshot");
        doThrow(failure).when(reader).rollback();

        assertThatThrownBy(() -> service.checkData(List.of(table), started, checked)).hasRootCause(failure);

        verify(reader).rollback();
        verify(source).evictConnection(reader);
        verify(writer).rollback();
        verify(writer, never()).commit();
        verifyNoInteractions(metadata, checked);
    }

    @Test
    void evictsReaderOnStreamingResultSetCloseFailure() throws SQLException {
        table.getColumns().getFirst().setDataType("VARCHAR");
        Statement stream = mock(Statement.class);
        ResultSet empty = rows();
        when(reader.createStatement(ResultSet.TYPE_FORWARD_ONLY, ResultSet.CONCUR_READ_ONLY)).thenReturn(stream);
        when(stream.executeQuery(dialect.buildCheckQuerySql(table))).thenReturn(empty);
        when(writer.prepareStatement(anyString())).thenReturn(mock(PreparedStatement.class));
        doThrow(new SQLException("bad packet")).when(empty).close();

        assertThatThrownBy(() -> service.checkData(List.of(table))).hasRootCauseMessage("bad packet");

        InOrder order = inOrder(stream, reader, source);
        order.verify(stream).close();
        order.verify(source).evictConnection(reader);
        order.verify(reader).close();
        verify(reader, never()).rollback();
        verify(writer).rollback();
        verify(writer, never()).commit();
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void textAndCompositeKeysStillUseStreamingAndLookup(boolean composite) throws SQLException {
        ColumnMetadata name = ColumnMetadata.builder().columnName("name").dataType("VARCHAR").build();
        table.setColumns(List.of(table.getColumns().getFirst(), name));
        table.setPrimaryKeyColumns(composite ? List.of("id", "name") : List.of("name"));
        Statement stream = mock(Statement.class);
        PreparedStatement lookup = mock(PreparedStatement.class);
        ResultSet row = rows(LOW);
        ResultSet match = rows(LOW);
        when(reader.createStatement(ResultSet.TYPE_FORWARD_ONLY, ResultSet.CONCUR_READ_ONLY)).thenReturn(stream);
        when(stream.executeQuery(dialect.buildCheckQuerySql(table))).thenReturn(row);
        when(writer.prepareStatement(anyString())).thenReturn(lookup);
        when(lookup.executeQuery()).thenReturn(match);
        when(row.getObject("name")).thenReturn("item");
        when(match.getObject("name")).thenReturn("item");

        assertThat(service.checkData(List.of(table)).totalDiffsFound).isZero();

        verify(stream).setFetchSize(Integer.MIN_VALUE);
        verify(reader, never()).prepareStatement(anyString());
        verify(reader, never()).setAutoCommit(false);
        verify(lookup).executeQuery();
        verify(lookup).setObject(composite ? 2 : 1, "item", java.sql.Types.OTHER);
        verify(writer).commit();
    }

    private static ResultSet rows(BigDecimal... keys) throws SQLException {
        ResultSet rs = mock(ResultSet.class);
        int[] index = {-1};
        when(rs.next()).thenAnswer(call -> ++index[0] < keys.length);
        when(rs.getBigDecimal("id")).thenAnswer(call -> keys[index[0]]);
        when(rs.getObject("id")).thenAnswer(call -> keys[index[0]].toBigIntegerExact());
        return rs;
    }
}
