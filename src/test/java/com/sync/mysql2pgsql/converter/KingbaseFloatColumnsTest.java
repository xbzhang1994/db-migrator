package com.sync.mysql2pgsql.converter;

import com.sync.mysql2pgsql.model.ColumnMetadata;
import com.sync.mysql2pgsql.model.TableMetadata;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.util.DigestUtils;

import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.sql.SQLIntegrityConstraintViolationException;
import java.sql.Statement;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.contains;
import static org.mockito.ArgumentMatchers.startsWith;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class KingbaseFloatColumnsTest {
    private static final String INSERT = "INSERT INTO \"demo\".\"items\" VALUES (";

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void rejectsObsoleteBoundsAndAddsTheNewCheckOnlyOnce(boolean unsigned) throws SQLException {
        var column = ColumnMetadata.builder().columnName("amount").dataType("FLOAT")
                .declaredType("float(10,2)" + (unsigned ? " unsigned" : "")).build();
        var tables = List.of(TableMetadata.builder().targetSchema("demo").targetTable("items")
                .columns(List.of(column)).build());
        String legacyKey = "amount\nFLOAT(10,2)\n" + unsigned;
        String legacyName = "chk_mysql_float_" + DigestUtils.md5DigestAsHex(legacyKey.getBytes(StandardCharsets.UTF_8));
        try (var db = DriverManager.getConnection("jdbc:h2:mem:;MODE=PostgreSQL");
             var sql = db.createStatement()) {
            sql.execute("CREATE SCHEMA \"demo\"");
            sql.execute("CREATE TABLE \"demo\".\"items\" (\"amount\" REAL, CONSTRAINT \"" + legacyName
                    + "\" CHECK (\"amount\" BETWEEN '" + (unsigned ? "0" : "-99999999.99")
                    + "'::float4 AND '99999999.99'::float4))");
            sql.execute(INSERT + "100000000)");
            sql.execute("DELETE FROM \"demo\".\"items\"");
            sql.execute(INSERT + "99999992)");

            // H2 执行真实约束 DDL 和写入，用等价的元数据查询代替金仓系统表，跳过专用锁语法。
            var target = mock(Connection.class);
            var ddl = mock(Statement.class);
            when(target.createStatement()).thenReturn(ddl);
            when(ddl.execute(startsWith("ALTER TABLE"))).thenAnswer(call -> sql.execute(call.getArgument(0, String.class)));
            when(target.prepareStatement(contains("pg_catalog.pg_constraint"))).thenAnswer(call -> db.prepareStatement("""
                    SELECT 'float4', 655366, EXISTS (
                        SELECT 1 FROM INFORMATION_SCHEMA.TABLE_CONSTRAINTS
                        WHERE CONSTRAINT_NAME = ? AND CONSTRAINT_TYPE = 'CHECK'
                            AND TABLE_SCHEMA = 'demo' AND TABLE_NAME = 'items'
                    ) WHERE ? = '"demo"."items"' AND ? = 'amount'
                    """));

            assertThatThrownBy(() -> KingbaseFloatColumns.verify(target, tables))
                    .isInstanceOf(SQLException.class).hasMessageContainingAll("amount", "全量结构同步");
            verify(target, never()).createStatement();
            KingbaseFloatColumns.apply(target, tables);
            KingbaseFloatColumns.apply(target, tables);
            KingbaseFloatColumns.verify(target, tables);
            verify(ddl).execute(startsWith("LOCK TABLE"));
            verify(ddl).execute(contains("ADD CONSTRAINT \"chk_mysql_float_v2_"));
            verify(ddl, never()).execute(contains("DROP CONSTRAINT"));
            assertThatThrownBy(() -> sql.execute(INSERT + "100000000)"))
                    .isInstanceOf(SQLIntegrityConstraintViolationException.class);
            assertThatThrownBy(() -> sql.execute(INSERT + "-100000000)"))
                    .isInstanceOf(SQLIntegrityConstraintViolationException.class);
            if (unsigned) {
                assertThatThrownBy(() -> sql.execute(INSERT + "-1)"))
                        .isInstanceOf(SQLIntegrityConstraintViolationException.class);
            } else {
                sql.execute(INSERT + "-1)");
            }
        }
    }
}
