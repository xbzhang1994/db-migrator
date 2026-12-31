package com.sync.mysql2pgsql.service;

import com.sync.mysql2pgsql.config.AutoIncrementalConfig;
import com.sync.mysql2pgsql.config.SyncProperties;
import com.sync.mysql2pgsql.dialect.KingbaseTargetDialect;
import com.sync.mysql2pgsql.model.SyncPhase;
import com.sync.mysql2pgsql.model.SyncProgress;
import com.sync.mysql2pgsql.model.SyncStatus;
import com.sync.mysql2pgsql.model.TableMetadata;
import com.sync.mysql2pgsql.repository.MetadataRepository;
import com.zaxxer.hikari.HikariDataSource;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;
import org.springframework.core.io.ClassPathResource;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.init.ResourceDatabasePopulator;
import org.springframework.scheduling.TaskScheduler;

import java.sql.SQLException;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;

import static java.time.Duration.ofSeconds;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

class SyncLifecycleTest {
    private final HikariDataSource h2 = new HikariDataSource();
    private final AnnotationConfigApplicationContext context = new AnnotationConfigApplicationContext();
    private final DDLSyncService ddl = mock(DDLSyncService.class);
    private final DataSyncService writes = mock(DataSyncService.class);
    private final DataCheckService checks = mock(DataCheckService.class);
    private final JdbcTemplate jdbc = new JdbcTemplate(h2);
    private final MetadataRepository metadata = new MetadataRepository(jdbc);
    private SyncOrchestrator orchestrator;

    @BeforeEach
    void prepare() {
        h2.setJdbcUrl("jdbc:h2:mem:" + UUID.randomUUID());
        new ResourceDatabasePopulator(new ClassPathResource("schema.sql")).execute(h2);
        var properties = new SyncProperties();
        properties.getSource().setUrl("jdbc:mysql://example.invalid/source");
        properties.getTarget().setUrl("jdbc:kingbase8://example.invalid/target");
        orchestrator = new SyncOrchestrator(ddl, writes, mock(IncrementalSyncService.class), checks, metadata,
                new AutoIncrementalConfig(), mock(TaskScheduler.class), new KingbaseTargetDialect(), properties);
        context.registerBean(SyncOrchestrator.class, () -> orchestrator);
    }

    @AfterEach
    void close() {
        context.close();
        h2.close();
    }

    @Test
    void startupOnlyFailsUnfinishedTasksAndPreservesLastCheckpoint() {
        metadata.registerTarget("existing");
        metadata.completeFullSync("existing");
        metadata.saveTaskStatus(SyncProgress.builder().taskId("done").status(SyncStatus.COMPLETED).build());
        metadata.saveTaskStatus(SyncProgress.builder().taskId("failed").status(SyncStatus.FAILED)
                .errorMessage("previous error").build());
        metadata.saveTaskStatus(SyncProgress.builder().taskId("unfinished").status(SyncStatus.RUNNING)
                .currentPhase(SyncPhase.DATA_CHECK).totalTables(9).completedTables(3).build());
        context.refresh();
        var task = orchestrator.getCurrentStatus();
        assertThat(task.getTaskId()).isEqualTo("unfinished");
        assertThat(task.getStatus()).isEqualTo(SyncStatus.FAILED);
        assertThat(task.getEndTime()).isNotNull();
        assertThat(task.getErrorMessage()).contains("未保存任务终态");
        assertThat(task.getCurrentPhase()).isEqualTo(SyncPhase.DATA_CHECK);
        assertThat(task.getCompletedTables()).isEqualTo(3);
        assertThat(task.getTotalTables()).isEqualTo(9);
        metadata.recoverInterruptedTasks();
        assertThat(metadata.getLatestTaskStatus().orElseThrow().getEndTime()).isEqualTo(task.getEndTime());
        assertThat(jdbc.queryForObject("SELECT status FROM sync_task_status WHERE task_id = 'done'", String.class))
                .isEqualTo("COMPLETED");
        assertThat(jdbc.queryForObject("SELECT error_message FROM sync_task_status WHERE task_id = 'failed'", String.class))
                .isEqualTo("previous error");
        assertThat(metadata.hasCompletedFullSync("existing")).isTrue();
    }

    @Test
    void springShutdownInterruptsWorkerAndWaitsForTerminalSave() throws Exception {
        var entered = new CountDownLatch(1);
        var blocked = new CountDownLatch(1);
        when(ddl.syncDDL()).thenAnswer(call -> {
            entered.countDown();
            try {
                blocked.await(15, TimeUnit.SECONDS);
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                throw new SQLException("DDL interrupted", interrupted);
            }
            return List.of();
        });
        context.refresh();
        orchestrator.startSync();
        try {
            assertThat(entered.await(5, TimeUnit.SECONDS)).isTrue();
            context.close();
            assertThat(orchestrator.isRunning()).isFalse();
            var task = metadata.getLatestTaskStatus().orElseThrow();
            assertThat(task.getStatus()).isEqualTo(SyncStatus.FAILED);
            assertThat(task.getErrorMessage()).contains("中断");
            assertThat(task.getEndTime()).isNotNull();
            assertThat(jdbc.queryForObject("SELECT full_sync_complete FROM sync_completion", Boolean.class)).isFalse();
            assertThatThrownBy(orchestrator::startSync).isInstanceOf(IllegalStateException.class);
            assertThatThrownBy(orchestrator::startAutoIncremental).isInstanceOf(IllegalStateException.class);
            verifyNoInteractions(writes, checks);
        } finally {
            blocked.countDown();
        }
    }

    @Test
    void fullRunPublishesActiveChecksAndRestoresDataTableTotalsOnCompletion() throws Exception {
        var a = table("a", true);
        var b = table("b", true);
        var unkeyed = table("no_key", false);
        var tables = List.of(a, b, unkeyed);
        when(ddl.syncDDL()).thenReturn(tables);
        when(ddl.filterDataTables(tables)).thenReturn(tables);
        doAnswer(call -> {
            Consumer<TableMetadata> done = call.getArgument(1);
            tables.forEach(done);
            return null;
        }).when(writes).fullSync(eq(tables), any());

        var checking = new CountDownLatch(1);
        var resume = new CountDownLatch(1);
        when(checks.checkData(eq(tables), any(), any())).thenAnswer(call -> {
            Consumer<TableMetadata> started = call.getArgument(1);
            Consumer<TableMetadata> done = call.getArgument(2);
            started.accept(a);
            started.accept(b);
            done.accept(a);
            checking.countDown();
            if (!resume.await(10, TimeUnit.SECONDS)) {
                throw new IllegalStateException("timeout");
            }
            done.accept(b);
            return new DataCheckService.DataCheckResult(3, 3);
        });
        context.refresh();
        orchestrator.startSync();
        SyncProgress checkingSnapshot;
        try {
            assertThat(checking.await(5, TimeUnit.SECONDS)).isTrue();
            checkingSnapshot = orchestrator.getCurrentStatus();
            assertThat(checkingSnapshot.getCurrentPhase()).isEqualTo(SyncPhase.DATA_CHECK);
            assertThat(checkingSnapshot.getTotalTables()).isEqualTo(2);
            assertThat(checkingSnapshot.getCompletedTables()).isEqualTo(1);
            assertThat(checkingSnapshot.getCurrentTable()).isEqualTo("demo.b");
            assertThat(metadata.getLatestTaskStatus().orElseThrow().getCurrentTable()).isNull();
        } finally {
            resume.countDown();
        }
        await().atMost(ofSeconds(5)).until(() -> !orchestrator.isRunning());
        assertThat(checkingSnapshot.getCompletedTables()).isEqualTo(1);
        var task = metadata.getLatestTaskStatus().orElseThrow();
        assertThat(task.getStatus()).isEqualTo(SyncStatus.COMPLETED);
        assertThat(task.getCompletedTables()).isEqualTo(3);
        assertThat(task.getTotalTables()).isEqualTo(3);
        assertThat(task.getCurrentTable()).isNull();
        assertThat(task.getCheckDiffsFixed()).isEqualTo(3);
        assertThat(jdbc.queryForObject("SELECT full_sync_complete FROM sync_completion", Boolean.class)).isTrue();
        verify(writes).adjustSequences(tables);
    }

    private TableMetadata table(String name, boolean hasKey) {
        return TableMetadata.builder().sourceDatabase("demo").sourceTable(name).hasPrimaryKey(hasKey).build();
    }
}
