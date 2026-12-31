package com.sync.mysql2pgsql.config;

import com.sync.mysql2pgsql.dialect.KingbaseTargetDialect;
import com.sync.mysql2pgsql.dialect.TargetDatabaseDialect;
import com.sync.mysql2pgsql.model.TableMetadata;
import com.sync.mysql2pgsql.repository.MetadataRepository;
import org.junit.jupiter.api.Test;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.autoconfigure.sql.init.SqlInitializationAutoConfiguration;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.SingleConnectionDataSource;
import org.springframework.jdbc.datasource.init.ResourceDatabasePopulator;
import org.springframework.core.io.ClassPathResource;

import java.sql.DriverManager;
import java.sql.SQLException;
import java.util.Properties;
import java.util.function.BooleanSupplier;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class TargetDatabasePreparationTest {
    @Test
    void initializesMetadataBeforePreparingTheTargetPool() throws SQLException {
        var properties = new SyncProperties();
        properties.getSource().setUrl("jdbc:h2:mem:source");
        properties.getSource().setDriverClassName("org.h2.Driver");
        properties.getTarget().setType("kingbase");
        properties.getTarget().setUrl("jdbc:h2:mem:target");
        properties.getTarget().setDriverClassName("org.h2.Driver");
        properties.getKingbase().setMetadataUrl("jdbc:h2:mem:metadata");
        var pools = mock(ConnectionPoolCalculator.class);
        when(pools.calculateMySQLPoolSize(any(), anyInt())).thenReturn(5);
        when(pools.calculatePostgreSQLPoolSize(any(), anyInt())).thenReturn(5);
        var dialect = mock(TargetDatabaseDialect.class);
        doAnswer(invocation -> {
            BooleanSupplier hasSyncState = invocation.getArgument(1);
            assertThat(hasSyncState.getAsBoolean()).isFalse();
            return null;
        }).when(dialect).prepareTargetDatabase(any(), any());

        new ApplicationContextRunner()
                .withConfiguration(AutoConfigurations.of(SqlInitializationAutoConfiguration.class))
                .withUserConfiguration(DataSourceConfig.class, MetadataRepository.class)
                .withBean(SyncProperties.class, () -> properties)
                .withBean(ConnectionPoolCalculator.class, () -> pools)
                .withBean(TargetDatabaseDialect.class, () -> dialect)
                .withPropertyValues("spring.sql.init.mode=always")
                .run(context -> {
                    assertThat(context).hasNotFailed().hasBean("targetDataSource");
                    verify(dialect).prepareTargetDatabase(any(), any());
                });
    }

    @Test
    void refusesCreationBeforeConnectingToMaintenanceAndPreservesOldProgress() throws SQLException {
        var properties = new SyncProperties();
        var config = properties.getTarget();
        config.setUrl("jdbc:kingbase8://example.invalid/demo");
        config.setDriverClassName("com.kingbase8.Driver");
        config.setUsername("tester");
        properties.getKingbase().setAutoCreateDatabase(true);
        var dialect = new KingbaseTargetDialect();
        var missing = new SQLException("missing", "3D000");
        try (var h2 = new SingleConnectionDataSource("jdbc:h2:mem:progress", true)) {
            new ResourceDatabasePopulator(new ClassPathResource("schema.sql")).execute(h2);
            var metadata = new MetadataRepository(new JdbcTemplate(h2));
            assertThat(metadata.hasSyncState()).isFalse();
            metadata.registerTarget("same-target");
            metadata.completeFullSync("same-target");
            assertThat(metadata.hasSyncState()).isTrue();
            metadata.clearAllMetadata();
            metadata.saveTableMetadata(TableMetadata.builder().sourceDatabase("demo").sourceTable("items")
                    .targetSchema("demo").targetTable("items").lastSyncId(500L).build());
            assertThat(metadata.hasSyncState()).isTrue();
            metadata.registerTarget("same-target");
            metadata.completeFullSync("same-target");

            try (var jdbc = mockStatic(DriverManager.class)) {
                jdbc.when(() -> DriverManager.getConnection(config.getUrl(), "tester", null)).thenThrow(missing);
                assertThatThrownBy(() -> dialect.prepareTargetDatabase(properties, metadata::hasSyncState))
                        .isInstanceOf(SQLException.class).hasCause(missing)
                        .hasMessageContainingAll("H2", "停止自动建库", "sync.kingbase.metadata-url");
                jdbc.verify(() -> DriverManager.getConnection(anyString(), any(Properties.class)), never());
            }
            assertThat(metadata.hasCompletedFullSync("same-target")).isTrue();
            assertThat(metadata.getAllTableMetadata().getFirst().getLastSyncId()).isEqualTo(500L);
        }
    }
}
