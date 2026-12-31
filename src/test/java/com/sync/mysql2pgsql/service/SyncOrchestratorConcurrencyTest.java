package com.sync.mysql2pgsql.service;

import com.sync.mysql2pgsql.config.AutoIncrementalConfig;
import com.sync.mysql2pgsql.config.SyncProperties;
import com.sync.mysql2pgsql.dialect.KingbaseTargetDialect;
import com.sync.mysql2pgsql.model.SyncProgress;
import com.sync.mysql2pgsql.model.SyncStatus;
import com.sync.mysql2pgsql.repository.MetadataRepository;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.springframework.scheduling.TaskScheduler;

import java.sql.SQLException;
import java.time.Instant;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static java.time.Duration.ofSeconds;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class SyncOrchestratorConcurrencyTest {
    private final MetadataRepository metadata = mock(MetadataRepository.class);
    private final DDLSyncService ddl = mock(DDLSyncService.class);
    private final AutoIncrementalConfig auto = new AutoIncrementalConfig();
    private final TaskScheduler scheduler = mock(TaskScheduler.class);
    private SyncOrchestrator orchestrator;

    @BeforeEach
    void setUp() {
        var properties = new SyncProperties();
        properties.getSource().setUrl("jdbc:mysql://example.invalid/source");
        properties.getTarget().setUrl("jdbc:kingbase8://example.invalid/target");
        var check = mock(DataCheckService.class);
        when(check.checkData(anyList(), any(), any())).thenReturn(new DataCheckService.DataCheckResult(0, 0));
        orchestrator = new SyncOrchestrator(ddl, mock(DataSyncService.class), mock(IncrementalSyncService.class),
                check, metadata, auto, scheduler, new KingbaseTargetDialect(), properties);
    }

    @ParameterizedTest
    @EnumSource(value = SyncStatus.class, names = {"COMPLETED", "FAILED"})
    void keepsTaskRunningUntilTerminalSaveFinishes(SyncStatus terminal) throws Exception {
        var saving = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        if (terminal == SyncStatus.FAILED) {
            when(ddl.syncDDL()).thenThrow(new SQLException("DDL failed")).thenReturn(List.of());
        }
        doAnswer(invocation -> {
            SyncProgress state = invocation.getArgument(0);
            if (state.getStatus() == terminal) {
                saving.countDown();
                if (!release.await(10, TimeUnit.SECONDS)) {
                    throw new IllegalStateException("等待释放终态写入超时");
                }
            }
            return null;
        }).when(metadata).saveTaskStatus(any());

        orchestrator.startSync();
        var first = orchestrator.getCurrentStatus();
        try {
            assertThat(saving.await(5, TimeUnit.SECONDS)).isTrue();
            assertThat(orchestrator.isRunning()).isTrue();
            assertThat(orchestrator.getCurrentStatus().getStatus()).isEqualTo(SyncStatus.RUNNING);
            assertThat(orchestrator.getCurrentStatus().getEndTime()).isNull();
            assertThatThrownBy(orchestrator::startSync).isInstanceOf(IllegalStateException.class);
            assertThatThrownBy(orchestrator::resetMetadata).isInstanceOf(IllegalStateException.class);
            assertThatThrownBy(orchestrator::startAutoIncremental).isInstanceOf(IllegalStateException.class);
            verify(metadata, never()).clearAllMetadata();
        } finally {
            release.countDown();
        }
        awaitStatus(terminal);
        assertThat(first.getStatus()).isEqualTo(SyncStatus.RUNNING);
        assertThat(orchestrator.getCurrentStatus().getTaskId()).isEqualTo(first.getTaskId());
        assertThat(orchestrator.getCurrentStatus().getEndTime()).isNotNull();

        orchestrator.startSync();
        String second = orchestrator.getCurrentStatus().getTaskId();
        assertThat(second).isNotEqualTo(first.getTaskId());
        awaitStatus(SyncStatus.COMPLETED);
        assertThat(orchestrator.getCurrentStatus().getTaskId()).isEqualTo(second);
        orchestrator.resetMetadata();
        assertThat(orchestrator.getCurrentStatus().getStatus()).isEqualTo(SyncStatus.IDLE);
    }

    @Test
    void releasesFailedTaskEvenWhenSavingBothTerminalStatesFails() {
        doAnswer(invocation -> {
            SyncProgress progress = invocation.getArgument(0);
            if (progress.getStatus() != SyncStatus.RUNNING) {
                throw new IllegalStateException("metadata unavailable");
            }
            return null;
        }).when(metadata).saveTaskStatus(any());
        orchestrator.startSync();
        awaitStatus(SyncStatus.FAILED);
        assertThat(orchestrator.getCurrentStatus().getErrorMessage()).isEqualTo("metadata unavailable");
        assertThat(orchestrator.isRunning()).isFalse();
        orchestrator.resetMetadata();
        verify(metadata).clearAllMetadata();
    }

    @Test
    void handsOffToAutomaticSyncBeforeAllowingAnotherManualRun() {
        auto.setEnabled(true);
        when(metadata.hasCompletedFullSync(anyString())).thenReturn(false, true);
        orchestrator.startSync();
        awaitStatus(SyncStatus.COMPLETED);
        verify(scheduler).schedule(any(Runnable.class), any(Instant.class));
        assertThat(orchestrator.getAutoIncrementalStatus().isRunning()).isTrue();
        assertThatThrownBy(orchestrator::startSync).isInstanceOf(IllegalStateException.class);
        orchestrator.stopAutoIncremental();
    }

    @Test
    void automaticHandoffAlsoRequiresTheFullSyncMarker() {
        auto.setEnabled(true);
        orchestrator.startSync();
        awaitStatus(SyncStatus.FAILED);
        assertThat(orchestrator.getCurrentStatus().getErrorMessage()).contains("首次全量同步");
        verify(scheduler, never()).schedule(any(Runnable.class), any(Instant.class));
    }

    @Test
    void schedulerFailureDoesNotLeaveAnActiveTaskOrAnAutomaticLoop() {
        auto.setEnabled(true);
        when(metadata.hasCompletedFullSync(anyString())).thenReturn(false, true, false);
        when(scheduler.schedule(any(Runnable.class), any(Instant.class)))
                .thenThrow(new IllegalStateException("scheduler rejected"));
        orchestrator.startSync();
        awaitStatus(SyncStatus.FAILED);
        assertThat(orchestrator.getCurrentStatus().getErrorMessage()).isEqualTo("scheduler rejected");
        assertThat(orchestrator.getAutoIncrementalStatus().isRunning()).isFalse();
        auto.setEnabled(false);
        orchestrator.startSync();
        awaitStatus(SyncStatus.COMPLETED);
    }

    private void awaitStatus(SyncStatus expected) {
        await().atMost(ofSeconds(5)).until(() -> orchestrator.getCurrentStatus().getStatus() == expected);
    }
}
