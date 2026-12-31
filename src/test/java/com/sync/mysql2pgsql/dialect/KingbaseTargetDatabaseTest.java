package com.sync.mysql2pgsql.dialect;

import com.sync.mysql2pgsql.config.SyncProperties;
import com.sync.mysql2pgsql.converter.MySQL2KingbaseConverter;
import com.sync.mysql2pgsql.factory.TargetDialectFactory;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentCaptor;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.Properties;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.contains;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class KingbaseTargetDatabaseTest {
    private static final String URL = "jdbc:kingbase8://example.invalid:54321/my%22db?ssl=true";
    private final SyncProperties properties = new SyncProperties();
    private final TargetDatabaseDialect dialect = TargetDialectFactory.create("kingbase");

    KingbaseTargetDatabaseTest() {
        var target = properties.getTarget();
        target.setType("kingbase");
        target.setDriverClassName("com.kingbase8.Driver");
        target.setUrl(URL);
        target.setUsername("tester");
    }

    @ParameterizedTest
    @CsvSource({"SQL_ASCII,C", "UTF8,C"})
    void refusesIncompatibleExistingDatabaseAndDoesNotAttemptToRecreateIt(String encoding, String collation)
            throws SQLException {
        var target = database(encoding, collation);
        properties.getKingbase().setAutoCreateDatabase(true);
        try (var jdbc = mockStatic(DriverManager.class)) {
            jdbc.when(() -> DriverManager.getConnection(URL, "tester", null)).thenReturn(target);
            assertThatThrownBy(() -> dialect.prepareTargetDatabase(properties, () -> true))
                    .isInstanceOf(SQLException.class).hasMessageContainingAll("UTF8 + utf8_general_ci", encoding, collation);
            jdbc.verify(() -> DriverManager.getConnection(URL, "tester", null));
            jdbc.verify(() -> DriverManager.getConnection(anyString(), any(Properties.class)), never());
        }
        verify(target).close();
    }

    @Test
    void disabledCheckStillRequiresMysqlModeAndNeverCreatesDatabase() throws SQLException {
        properties.getKingbase().setRequireUtf8GeneralCi(false);
        properties.getKingbase().setAutoCreateDatabase(true);
        try (var jdbc = mockStatic(DriverManager.class)) {
            dialect.prepareTargetDatabase(properties, () -> true);
            jdbc.verifyNoInteractions();
        }
        var target = database("SQL_ASCII", "C");
        new MySQL2KingbaseConverter(properties).validateTarget(target);
        verify(target.createStatement(), never()).executeQuery(contains("pg_database"));
        when(target.createStatement().executeQuery("SHOW database_mode").getString(1)).thenReturn("pg");
        assertThatThrownBy(() -> new MySQL2KingbaseConverter(properties).validateTarget(target))
                .isInstanceOf(SQLException.class).hasMessageContaining("MySQL 兼容模式");
    }

    @ParameterizedTest
    @ValueSource(strings = {"3D000", "28P01", "08001"})
    void onlyAnExplicitlyEnabledMissingDatabaseCanTriggerCreation(String sqlState) {
        properties.getKingbase().setAutoCreateDatabase(!"3D000".equals(sqlState));
        var original = new SQLException("connection failed", sqlState);
        try (var jdbc = mockStatic(DriverManager.class)) {
            jdbc.when(() -> DriverManager.getConnection(URL, "tester", null)).thenThrow(original);
            assertThatThrownBy(() -> dialect.prepareTargetDatabase(properties, () -> true)).isSameAs(original);
            jdbc.verify(() -> DriverManager.getConnection(URL, "tester", null));
            jdbc.verify(() -> DriverManager.getConnection(anyString(), any(Properties.class)), never());
        }
    }

    @Test
    void createsOnlyTheMissingDatabaseThenVerifiesIt() throws SQLException {
        properties.getKingbase().setAutoCreateDatabase(true);
        properties.getKingbase().setMaintenanceDatabase("admin_db");
        Connection maintenance = database("SQL_ASCII", "C");
        Connection target = database("UTF8", "utf8_general_ci");
        var options = ArgumentCaptor.forClass(Properties.class);
        SQLException missing = new SQLException("missing", "3D000");
        try (var jdbc = mockStatic(DriverManager.class)) {
            jdbc.when(() -> DriverManager.getConnection(URL, "tester", null))
                    .thenThrow(missing).thenReturn(target);
            jdbc.when(() -> DriverManager.getConnection(eq("jdbc:kingbase8://example.invalid:54321/admin_db"),
                    options.capture())).thenReturn(maintenance);
            dialect.prepareTargetDatabase(properties, () -> false);
        }
        assertThat(options.getValue()).containsEntry("ssl", "true").containsEntry("user", "tester")
                .doesNotContainKey("DBNAME");
        verify(maintenance.createStatement()).execute("CREATE DATABASE \"my\"\"db\" TEMPLATE template0 "
                + "ENCODING 'UTF8' COLLATE utf8_general_ci");
        verify(maintenance).close();
        verify(target.createStatement()).executeQuery(contains("pg_catalog.pg_database"));
        verify(target).close();
    }

    @Test
    void postgresStillUsesItsOwnSessionInitialization() throws SQLException {
        var postgres = TargetDialectFactory.create("postgresql");
        try (var jdbc = mockStatic(DriverManager.class)) {
            postgres.prepareTargetDatabase(new SyncProperties(), () -> true);
            jdbc.verifyNoInteractions();
        }
        assertThat(postgres.getConnectionInitSql()).contains("mysql2pgsql.synchronizing");
    }

    private static Connection database(String encoding, String collation) throws SQLException {
        Connection connection = mock(Connection.class);
        Statement statement = mock(Statement.class);
        when(connection.createStatement()).thenReturn(statement);
        ResultSet mode = mock(ResultSet.class);
        when(statement.executeQuery("SHOW database_mode")).thenReturn(mode);
        when(mode.next()).thenReturn(true);
        when(mode.getString(1)).thenReturn("mysql");
        ResultSet settings = mock(ResultSet.class);
        when(statement.executeQuery(contains("pg_catalog.pg_database"))).thenReturn(settings);
        when(settings.next()).thenReturn(true);
        when(settings.getString(1)).thenReturn(encoding);
        when(settings.getString(2)).thenReturn(collation);
        return connection;
    }
}
