package com.sync.mysql2pgsql.dialect;

import com.sync.mysql2pgsql.model.TableMetadata;
import org.junit.jupiter.api.Test;

import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.contains;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class MySQLSourceDialectTest {
    @Test
    void checksIntegerKeysWithQuotedIdentifiersAndBoundPageLimits() {
        MySQLSourceDialect dialect = new MySQLSourceDialect();
        TableMetadata table = TableMetadata.builder().sourceDatabase("src").sourceTable("order")
                .primaryKeyColumns(List.of("key`id")).build();

        assertThat(dialect.supportsKeysetCheck()).isTrue();
        assertThat(dialect.buildKeysetQuerySql(table, true))
                .isEqualTo("SELECT * FROM `src`.`order` ORDER BY `key``id` LIMIT ?");
        assertThat(dialect.buildKeysetQuerySql(table, false))
                .isEqualTo("SELECT * FROM `src`.`order` WHERE (`key``id` > ?) ORDER BY `key``id` LIMIT ?");
    }

    @Test
    void retainsFullTypeAndCollationOnTheirOwnColumns() throws SQLException {
        Connection source = mock(Connection.class);
        DatabaseMetaData meta = mock(DatabaseMetaData.class);
        when(source.getMetaData()).thenReturn(meta);
        when(meta.getSearchStringEscape()).thenReturn("\\");
        ResultSet columns = mock(ResultSet.class);
        when(meta.getColumns("demo", null, "items", "%")).thenReturn(columns);
        when(columns.next()).thenReturn(true, true, false);
        when(columns.getString("COLUMN_NAME")).thenReturn("top", "title");
        when(columns.getString("TYPE_NAME")).thenReturn("DOUBLE", "VARCHAR");

        PreparedStatement attributes = mock(PreparedStatement.class);
        when(source.prepareStatement(contains("COLUMN_TYPE, EXTRA, GENERATION_EXPRESSION, COLLATION_NAME")))
                .thenReturn(attributes);
        ResultSet details = mock(ResultSet.class);
        when(attributes.executeQuery()).thenReturn(details);
        when(details.next()).thenReturn(true, true, false);
        when(details.getString("COLUMN_NAME")).thenReturn("title", "top");
        when(details.getString("COLUMN_TYPE")).thenReturn("varchar(80)", "double(10,2) unsigned");
        when(details.getString("COLLATION_NAME")).thenReturn("utf8mb4_unicode_ci", (String) null);

        when(meta.getPrimaryKeys("demo", null, "items")).thenReturn(mock(ResultSet.class));
        when(meta.getIndexInfo("demo", null, "items", false, true)).thenReturn(mock(ResultSet.class));
        PreparedStatement comments = mock(PreparedStatement.class);
        when(source.prepareStatement(contains("TABLE_COMMENT"))).thenReturn(comments);
        when(comments.executeQuery()).thenReturn(mock(ResultSet.class));

        var result = new MySQLSourceDialect().getTableMetadata(source, "demo", "items").getColumns();
        assertThat(result.getFirst().getDataType()).isEqualTo("DOUBLE");
        assertThat(result.getFirst().getDeclaredType()).isEqualTo("double(10,2) unsigned");
        assertThat(result.getFirst().getCollationName()).isNull();
        assertThat(result.getLast().getCollationName()).isEqualTo("utf8mb4_unicode_ci");
    }
}
