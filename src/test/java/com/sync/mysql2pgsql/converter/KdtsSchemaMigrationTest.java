package com.sync.mysql2pgsql.converter;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.sync.mysql2pgsql.config.SyncProperties;
import com.sync.mysql2pgsql.converter.KdtsSchemaMigration.Target;
import com.sync.mysql2pgsql.model.TableMetadata;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.test.util.ReflectionTestUtils;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.doNothing;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoMoreInteractions;
import static org.mockito.Mockito.when;

class KdtsSchemaMigrationTest {
    private static final String RULES = """
            [
              {"sourceType":{"name":"DATETIME","lengthMin":0,"lengthMax":6},
               "targetType":{"name":"TIMESTAMP","lengthMin":0,"lengthMax":6}},
              {"sourceType":{"name":"TIMESTAMP"},"targetType":{"name":"TIMESTAMP"}}
            ]
            """;
    private final ObjectMapper mapper = new ObjectMapper();

    @TempDir
    Path conf;

    @Test
    void kingbaseUsesFractionalScaleAndDefaultsToZero() throws IOException {
        JsonNode rules = configure(Target.KINGBASE, "mysql_to_kingbase_pg.json");
        JsonNode datetime = rules.get(0);
        for (String side : new String[]{"sourceType", "targetType"}) {
            assertThat(datetime.path(side).has("lengthMin")).isFalse();
            assertThat(datetime.path(side).has("lengthMax")).isFalse();
        }
        assertThat(datetime.at("/targetType/name").asText()).isEqualTo("DATETIME");
        assertThat(datetime.path("regexMatchReplace").asBoolean()).isTrue();
        String explicit = datetime.at("/regularExpressions/0").asText();
        assertThat("DATETIME(0)").matches(explicit);
        assertThat("datetime(3)").matches(explicit);
        assertThat("DATETIME(6)").matches(explicit);
        assertThat("DATETIME").doesNotMatch(explicit);
        assertThat(datetime.at("/regularReplacements/0").asText()).isEqualTo("DATETIME(${SCALE})");
        assertThat("datetime").matches(datetime.at("/regularExpressions/1").asText());
        assertThat(datetime.at("/regularReplacements/1").asText()).isEqualTo("DATETIME(0)");
        assertThat(rules.get(1)).isEqualTo(mapper.readTree(RULES).get(1));
    }

    @Test
    void postgresqlKeepsOriginalTimeMappings() throws IOException {
        assertThat(configure(Target.POSTGRESQL, "mysql_to_pg.json")).isEqualTo(mapper.readTree(RULES));
    }

    @ParameterizedTest
    @EnumSource(Target.class)
    void identifiesConcurrentPartialCreationOnlyWhenNoObjectsFailed(Target type) throws IOException {
        KdtsSchemaMigration migration = new KdtsSchemaMigration(new SyncProperties(), type);
        Path log = conf.resolve("kdts.log");
        String trace = "java.util.ConcurrentModificationException: null\n";
        String summary = "TABLE - success: 682, failed: 0, ignored: 0, total: 682\n";
        Files.writeString(log, trace + summary);
        assertThatThrownBy(() -> migration.verifyResult(log, 693, 0))
                .isExactlyInstanceOf(KdtsSchemaMigration.ConcurrentSchemaJobException.class);
        assertThatThrownBy(() -> migration.verifyResult(log, 693, 1)).isExactlyInstanceOf(SQLException.class);
        Files.writeString(log, summary);
        assertThatThrownBy(() -> migration.verifyResult(log, 693, 0)).isExactlyInstanceOf(SQLException.class);
        Files.writeString(log, trace + summary.replace("failed: 0", "failed: 1"));
        assertThatThrownBy(() -> migration.verifyResult(log, 693, 0)).isExactlyInstanceOf(SQLException.class);
        Files.writeString(log, trace + summary.replace("682", "0"));
        assertThatThrownBy(() -> migration.verifyResult(log, 693, 0)).isExactlyInstanceOf(SQLException.class);
        Files.writeString(log, "java.util.ConcurrentModificationExceptionWrapper\n" + summary);
        assertThatThrownBy(() -> migration.verifyResult(log, 693, 0)).isExactlyInstanceOf(SQLException.class);
    }

    @ParameterizedTest
    @EnumSource(Target.class)
    void serialModeGroupsTablesInEncounterOrderAndRechecksAllTables(Target type) throws SQLException {
        Connection source = mock(Connection.class);
        Connection target = mock(Connection.class);
        var a = TableMetadata.builder().sourceDatabase("warehouse").sourceTable("a").build();
        var b = TableMetadata.builder().sourceDatabase("billing").sourceTable("b").build();
        var c = TableMetadata.builder().sourceDatabase("warehouse").sourceTable("c").build();
        var all = List.of(a, b, c);
        var settings = new SyncProperties();
        settings.getSource().setKdtsSerialByDatabase(true);
        var migration = spy(new KdtsSchemaMigration(settings, type));
        String version = type == Target.KINGBASE ? "V9" : "15";
        doNothing().when(migration).run(List.of(a, c), "5.7", version, true);
        doNothing().when(migration).run(List.of(b), "5.7", version, false);
        try (var catalog = mockStatic(MySQLSchemaSupport.class)) {
            catalog.when(() -> MySQLSchemaSupport.needsVendorIndexes(source, List.of(a, c))).thenReturn(true);
            catalog.when(() -> MySQLSchemaSupport.findMissingTables(target, all)).thenReturn(List.of(), List.of(b));
            migration.provisionMissingTables(source, target, all, "5.7", version);
            var order = inOrder(migration);
            order.verify(migration).run(List.of(a, c), "5.7", version, true);
            order.verify(migration).run(List.of(b), "5.7", version, false);
            catalog.verify(() -> MySQLSchemaSupport.findMissingTables(target, all));
            assertThatThrownBy(() -> migration.provisionMissingTables(source, target, all, "5.7", version))
                    .isInstanceOf(SQLException.class).hasMessageContaining("仍有缺表");
        }
    }

    @Test
    void keepsKingbaseSchemasTogetherWhenThereAreCrossDatabaseForeignKeys() throws SQLException {
        Connection source = mock(Connection.class);
        Connection target = mock(Connection.class);
        var a = TableMetadata.builder().sourceDatabase("warehouse").sourceTable("a").build();
        var b = TableMetadata.builder().sourceDatabase("billing").sourceTable("b").build();
        var all = List.of(a, b);
        var settings = new SyncProperties();
        settings.getSource().setKdtsSerialByDatabase(true);
        var migration = spy(new KdtsSchemaMigration(settings, Target.KINGBASE));
        var foreignKeys = mock(PreparedStatement.class);
        var indexes = mock(PreparedStatement.class);
        var keys = mock(ResultSet.class);
        when(source.prepareStatement(org.mockito.ArgumentMatchers.contains("KEY_COLUMN_USAGE"))).thenReturn(foreignKeys);
        when(source.prepareStatement(org.mockito.ArgumentMatchers.contains("statistics"))).thenReturn(indexes);
        when(foreignKeys.executeQuery()).thenReturn(mock(ResultSet.class), keys);
        when(keys.next()).thenReturn(true);
        when(indexes.executeQuery()).thenReturn(mock(ResultSet.class));
        doNothing().when(migration).run(all, "5.7", "V9", false);
        migration.provisionMissingTables(source, target, all, "5.7", "V9");
        verify(foreignKeys).setString(1, "billing");
        verify(migration).run(all, "5.7", "V9", false);
    }

    @ParameterizedTest
    @EnumSource(Target.class)
    void retriesOnlyMissingTablesByDatabaseAndChecksThatTheyExist(Target type) throws SQLException {
        Connection source = mock(Connection.class);
        Connection target = mock(Connection.class);
        TableMetadata created = TableMetadata.builder().sourceDatabase("a").sourceTable("t").build();
        TableMetadata pending = TableMetadata.builder().sourceDatabase("b").sourceTable("t").build();
        TableMetadata sibling = TableMetadata.builder().sourceDatabase("b").sourceTable("u").build();
        TableMetadata another = TableMetadata.builder().sourceDatabase("c").sourceTable("t").build();
        List<TableMetadata> all = List.of(created, pending, sibling, another);
        List<TableMetadata> missing = List.of(pending, sibling, another);
        KdtsSchemaMigration migration = spy(new KdtsSchemaMigration(new SyncProperties(), type));
        String version = type == Target.KINGBASE ? "V9" : "15";
        doThrow(new KdtsSchemaMigration.ConcurrentSchemaJobException("partial"))
                .when(migration).run(all, "5.7", version, false);
        doNothing().when(migration).run(List.of(pending, sibling), "5.7", version, false);
        doNothing().when(migration).run(List.of(another), "5.7", version, true);
        try (var catalog = mockStatic(MySQLSchemaSupport.class)) {
            catalog.when(() -> MySQLSchemaSupport.findMissingTables(target, all)).thenReturn(missing);
            catalog.when(() -> MySQLSchemaSupport.needsVendorIndexes(source, List.of(another))).thenReturn(true);
            catalog.when(() -> MySQLSchemaSupport.findMissingTables(target, missing)).thenReturn(List.of());
            migration.provisionMissingTables(source, target, all, "5.7", version);
            verify(migration).run(List.of(pending, sibling), "5.7", version, false);
            verify(migration).run(List.of(another), "5.7", version, true);
            catalog.verify(() -> MySQLSchemaSupport.findMissingTables(target, missing));
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void stopsIfCatalogShowsNoPartialSuccess(boolean allMissing) throws SQLException {
        Connection source = mock(Connection.class);
        Connection target = mock(Connection.class);
        var all = List.of(TableMetadata.builder().sourceDatabase("a").sourceTable("t").build(),
                TableMetadata.builder().sourceDatabase("b").sourceTable("t").build());
        var migration = spy(new KdtsSchemaMigration(new SyncProperties(), Target.KINGBASE));
        var failure = new KdtsSchemaMigration.ConcurrentSchemaJobException("partial");
        doThrow(failure).when(migration).run(all, "5.7", "V9", false);
        try (var catalog = mockStatic(MySQLSchemaSupport.class)) {
            catalog.when(() -> MySQLSchemaSupport.findMissingTables(target, all))
                    .thenReturn(allMissing ? all : List.of());
            assertThatThrownBy(() -> migration.provisionMissingTables(source, target, all, "5.7", "V9"))
                    .isSameAs(failure);
            verify(migration).provisionMissingTables(source, target, all, "5.7", "V9");
            verify(migration).run(all, "5.7", "V9", false);
            verifyNoMoreInteractions(migration);
        }
    }

    @Test
    void stopsAfterOneRetryIfTablesAreStillMissing() throws SQLException {
        Connection source = mock(Connection.class);
        Connection target = mock(Connection.class);
        var all = List.of(TableMetadata.builder().sourceDatabase("a").sourceTable("t").build(),
                TableMetadata.builder().sourceDatabase("b").sourceTable("t").build());
        var missing = List.of(all.getLast());
        var migration = spy(new KdtsSchemaMigration(new SyncProperties(), Target.KINGBASE));
        var failure = new KdtsSchemaMigration.ConcurrentSchemaJobException("partial");
        doThrow(failure).when(migration).run(all, "5.7", "V9", false);
        doNothing().when(migration).run(missing, "5.7", "V9", false);
        try (var catalog = mockStatic(MySQLSchemaSupport.class)) {
            catalog.when(() -> MySQLSchemaSupport.findMissingTables(target, all)).thenReturn(missing);
            catalog.when(() -> MySQLSchemaSupport.findMissingTables(target, missing)).thenReturn(missing);
            assertThatThrownBy(() -> migration.provisionMissingTables(source, target, all, "5.7", "V9"))
                    .isExactlyInstanceOf(SQLException.class).hasMessageContaining("仍有缺表")
                    .hasSuppressedException(failure);
            verify(migration).run(missing, "5.7", "V9", false);
        }
    }

    private JsonNode configure(Target target, String filename) throws IOException {
        Path mapping = Files.createDirectories(conf.resolve("mapping_rule/data_type")).resolve(filename);
        Files.writeString(mapping, RULES);
        KdtsSchemaMigration migration = new KdtsSchemaMigration(new SyncProperties(), target);
        ReflectionTestUtils.invokeMethod(migration, "configureTypeOverrides", conf);
        return mapper.readTree(mapping.toFile());
    }
}
