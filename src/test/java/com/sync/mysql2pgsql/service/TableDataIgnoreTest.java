package com.sync.mysql2pgsql.service;

import com.sync.mysql2pgsql.config.AutoIncrementalConfig;
import com.sync.mysql2pgsql.config.SyncProperties;
import com.sync.mysql2pgsql.converter.DDLConverter;
import com.sync.mysql2pgsql.dialect.SourceDatabaseDialect;
import com.sync.mysql2pgsql.dialect.TargetDatabaseDialect;
import com.sync.mysql2pgsql.model.ColumnMetadata;
import com.sync.mysql2pgsql.model.SyncStatus;
import com.sync.mysql2pgsql.model.TableMetadata;
import com.sync.mysql2pgsql.repository.MetadataRepository;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentCaptor;
import org.springframework.boot.context.properties.bind.Bindable;
import org.springframework.boot.context.properties.bind.Binder;
import org.springframework.boot.context.properties.source.MapConfigurationPropertySource;
import org.springframework.scheduling.TaskScheduler;

import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.Statement;
import java.time.Instant;
import java.util.List;
import java.util.Map;

import static java.time.Duration.ofSeconds;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class TableDataIgnoreTest {
    private static final String DATABASE = "artisan_xxl_job";
    private static final String LOG_TABLE = "xxl_job_log";
    private static final String OTHER_TABLE = "xxlXjobXlog";

    @ParameterizedTest
    @ValueSource(strings = {"postgresql", "kingbase"})
    void migratesTheStructureAndFiltersAllDataPhases(String targetType) throws Exception {
        SyncProperties properties = new Binder(new MapConfigurationPropertySource(Map.of(
                "sync.source.type", "mysql",
                "sync.source.url", "jdbc:mysql://localhost/source",
                "sync.target.type", targetType,
                "sync.target.url", "jdbc:" + targetType + "://localhost/target",
                "sync.ignore.table-data[0]", "%.XXL_JOB_LOG"
        ))).bind("sync", Bindable.of(SyncProperties.class)).get();

        TableMetadata logTable = table(LOG_TABLE);
        TableMetadata otherTable = table(OTHER_TABLE);
        List<TableMetadata> structureTables = List.of(logTable, otherTable);
        List<TableMetadata> dataTables = List.of(otherTable);
        DataSource sourceDataSource = mock(DataSource.class);
        DataSource targetDataSource = mock(DataSource.class);
        Connection source = mock(Connection.class);
        Connection target = mock(Connection.class);
        when(sourceDataSource.getConnection()).thenReturn(source);
        when(targetDataSource.getConnection()).thenReturn(target);
        when(target.createStatement()).thenReturn(mock(Statement.class));

        SourceDatabaseDialect sourceDialect = mock(SourceDatabaseDialect.class);
        TargetDatabaseDialect targetDialect = mock(TargetDatabaseDialect.class);
        DDLConverter converter = mock(DDLConverter.class);
        when(sourceDialect.getAllDatabases(source)).thenReturn(List.of(DATABASE));
        when(sourceDialect.getAllTables(source, DATABASE)).thenReturn(List.of(LOG_TABLE, OTHER_TABLE));
        when(sourceDialect.getTableMetadata(source, DATABASE, LOG_TABLE)).thenReturn(logTable);
        when(sourceDialect.getTableMetadata(source, DATABASE, OTHER_TABLE)).thenReturn(otherTable);
        when(converter.targetSchemaName(DATABASE)).thenReturn(DATABASE);
        when(targetDialect.requiresCompleteSync()).thenReturn(true);

        MetadataRepository metadata = mock(MetadataRepository.class);
        when(metadata.getAllTableMetadata()).thenReturn(structureTables);
        when(metadata.hasCompletedFullSync(anyString())).thenReturn(false, true);
        DDLSyncService ddl = new DDLSyncService(sourceDataSource, targetDataSource, properties, metadata,
                sourceDialect, converter, targetDialect);
        DataSyncService fullSync = mock(DataSyncService.class);
        IncrementalSyncService incrementalSync = mock(IncrementalSyncService.class);
        when(incrementalSync.incrementalSync(anyList())).thenReturn(new IncrementalSyncService.IncrementalSyncResult(0, 0));
        DataCheckService dataCheck = mock(DataCheckService.class);
        when(dataCheck.checkData(anyList(), any(), any())).thenReturn(new DataCheckService.DataCheckResult(0, 0));
        when(dataCheck.checkData(anyList())).thenReturn(new DataCheckService.DataCheckResult(0, 0));
        TaskScheduler scheduler = mock(TaskScheduler.class);
        AutoIncrementalConfig autoIncremental = new AutoIncrementalConfig();
        autoIncremental.setEnableDataCheck(true);
        SyncOrchestrator orchestrator = new SyncOrchestrator(ddl, fullSync, incrementalSync, dataCheck, metadata,
                autoIncremental, scheduler, targetDialect, properties);

        orchestrator.startSync();
        awaitCompletion(orchestrator);
        verify(converter).provisionTables(source, target, structureTables);
        verify(metadata).saveTableMetadata(logTable);
        verify(fullSync).fullSync(eq(dataTables), any());

        orchestrator.startSync();
        awaitCompletion(orchestrator);
        orchestrator.startAutoIncremental();
        ArgumentCaptor<Runnable> cycle = ArgumentCaptor.forClass(Runnable.class);
        verify(scheduler).schedule(cycle.capture(), any(Instant.class));
        cycle.getValue().run();
        orchestrator.stopAutoIncremental();

        verify(incrementalSync, times(2)).incrementalSync(dataTables);
        verify(converter, times(2)).validateExistingTables(target, dataTables);
        verify(dataCheck, times(2)).checkData(eq(dataTables), any(), any());
        verify(dataCheck).checkData(dataTables);
        verify(fullSync, times(3)).adjustSequences(dataTables);
        verify(sourceDialect).getTableMetadata(source, DATABASE, LOG_TABLE);
    }

    private static void awaitCompletion(SyncOrchestrator orchestrator) {
        await().atMost(ofSeconds(5)).untilAsserted(() -> {
            assertThat(orchestrator.getCurrentStatus().getStatus()).isEqualTo(SyncStatus.COMPLETED);
            assertThat(orchestrator.getCurrentStatus().getTotalTables()).isEqualTo(1);
        });
    }

    private static TableMetadata table(String name) {
        return TableMetadata.builder()
                .sourceDatabase(DATABASE)
                .sourceTable(name)
                .targetSchema(DATABASE)
                .targetTable(name)
                .columns(List.of(ColumnMetadata.builder().columnName("id").dataType("BIGINT").build()))
                .build();
    }
}
