package com.sync.mysql2pgsql.service;

import com.sync.mysql2pgsql.config.AutoIncrementalConfig;
import com.sync.mysql2pgsql.config.SyncProperties;
import com.sync.mysql2pgsql.dialect.TargetDatabaseDialect;
import com.sync.mysql2pgsql.model.SyncPhase;
import com.sync.mysql2pgsql.model.SyncProgress;
import com.sync.mysql2pgsql.model.SyncStatus;
import com.sync.mysql2pgsql.model.TableMetadata;
import com.sync.mysql2pgsql.repository.MetadataRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.scheduling.TaskScheduler;
import org.springframework.stereotype.Service;
import org.springframework.util.DigestUtils;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.LocalDateTime;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

@Slf4j
@Service
@RequiredArgsConstructor
public class SyncOrchestrator {

    private final DDLSyncService ddlSyncService;
    private final DataSyncService dataSyncService;
    private final IncrementalSyncService incrementalSyncService;
    private final DataCheckService dataCheckService;
    private final MetadataRepository metadataRepository;
    private final AutoIncrementalConfig autoIncrementalConfig;
    private final TaskScheduler taskScheduler;
    private final TargetDatabaseDialect targetDialect;
    private final SyncProperties syncProperties;

    private final AtomicReference<SyncProgress> currentProgress = new AtomicReference<>();
    private final AtomicBoolean autoIncrementalRunning = new AtomicBoolean(false);
    private boolean incrementalCycleRunning;

    private ScheduledFuture<?> autoIncrementalTask;
    private LocalDateTime lastIncrementalTime;

    /**
     * 启动同步流程（自动判断全量/增量）
     */
    public synchronized void startSync() {
        if (targetDialect.requiresCompleteSync() && (autoIncrementalRunning.get() || incrementalCycleRunning)) {
            throw new IllegalStateException("自动增量同步已启动，请停止后再启动手动同步");
        }
        // 检查是否已经有任务在运行
        SyncProgress existing = currentProgress.get();
        if (existing != null && existing.getStatus() == SyncStatus.RUNNING) {
            log.warn("同步任务已在运行中，taskId: {}", existing.getTaskId());
            throw new IllegalStateException("同步任务已在运行中");
        }

        // 创建新的任务
        String taskId = "SYNC-" + UUID.randomUUID().toString().substring(0, 8);
        SyncProgress progress = SyncProgress.builder()
                .taskId(taskId)
                .status(SyncStatus.RUNNING)
                .startTime(LocalDateTime.now())
                .build();

        metadataRepository.saveTaskStatus(progress);
        currentProgress.set(progress);

        log.info("========================================");
        log.info("同步任务启动: {}", taskId);
        log.info("========================================");

        // 在新线程中执行同步（避免阻塞 API 调用）
        Thread.ofVirtual().start(() -> {
            try {
                executeSync(progress);
            } catch (Exception e) {
                log.error("同步任务执行失败", e);
                progress.setStatus(SyncStatus.FAILED);
                progress.setErrorMessage(e.getMessage());
                progress.setEndTime(LocalDateTime.now());
                metadataRepository.saveTaskStatus(progress);
                currentProgress.set(progress);
            }
        });
    }

    /**
     * 执行同步流程
     */
    private void executeSync(SyncProgress progress) throws Exception {
        // 检查是否首次运行
        boolean strict = targetDialect.requiresCompleteSync();
        String targetKey = strict ? targetKey() : null;
        if (strict) {
            metadataRepository.registerTarget(targetKey);
        }
        boolean isFirstRun = strict ? !metadataRepository.hasCompletedFullSync(targetKey)
                : metadataRepository.isFirstRun();
        log.info("运行模式: {}", isFirstRun ? "首次运行（全量同步）" : "增量运行");

        List<TableMetadata> tables;

        if (isFirstRun) {
            // 首次运行：DDL 同步 + 全量数据同步
            tables = executeFirstRun(progress);
        } else {
            // 增量运行：增量数据同步
            tables = executeIncrementalRun(progress);
        }

        // 数据核对（总是执行）
        executeDataCheck(progress, tables);

        // 增量同步和数据核对修复都会带着源数据的 id 写入，序列不会随之推进，这里再调一次
        dataSyncService.adjustSequences(tables);
        if (strict && isFirstRun) {
            metadataRepository.completeFullSync(targetKey);
        }

        // 任务完成
        progress.setStatus(SyncStatus.COMPLETED);
        progress.setEndTime(LocalDateTime.now());
        metadataRepository.saveTaskStatus(progress);
        currentProgress.set(progress);

        log.info("========================================");
        log.info("同步任务完成: {}", progress.getTaskId());
        log.info("总耗时: {} 秒",
                java.time.Duration.between(progress.getStartTime(), progress.getEndTime()).getSeconds());
        log.info("========================================");

        // 如果启用了自动增量同步，启动自动增量循环
        if (autoIncrementalConfig.isEnabled()) {
            int delay = isFirstRun ? autoIncrementalConfig.getInitialDelaySeconds()
                    : autoIncrementalConfig.getIntervalSeconds();
            log.info("自动增量同步已启用，将在 {} 秒后开始{}增量同步循环",
                    delay, isFirstRun ? "第一轮" : "");
            startAutoIncremental(delay);
        }
    }

    /**
     * 首次运行流程
     */
    private List<TableMetadata> executeFirstRun(SyncProgress progress) throws Exception {
        log.info(">>> 阶段 1: DDL 同步");
        progress.setCurrentPhase(SyncPhase.DDL_SYNC);
        metadataRepository.saveTaskStatus(progress);

        List<TableMetadata> structureTables = ddlSyncService.syncDDL();
        List<TableMetadata> tables = ddlSyncService.filterDataTables(structureTables);
        progress.setTotalTables(tables.size());
        metadataRepository.saveTaskStatus(progress);

        log.info(">>> 阶段 2: 全量数据同步");
        progress.setCurrentPhase(SyncPhase.FULL_SYNC);
        progress.setCompletedTables(0);
        metadataRepository.saveTaskStatus(progress);

        // 每张表同步成功后更新进度（回调在工作线程并发执行，加锁保证计数和当前表一起写入）
        // 状态接口读的是同一个 progress 对象，所以这里只改内存，不逐表写 H2
        AtomicInteger doneTables = new AtomicInteger();
        dataSyncService.fullSync(tables, table -> {
            synchronized (progress) {
                progress.setCompletedTables(doneTables.incrementAndGet());
                progress.setCurrentTable(table.getSourceDatabase() + "." + table.getSourceTable());
            }
        });
        // 最终值取实际成功的表数（失败的表不计入）
        synchronized (progress) {
            progress.setCompletedTables(doneTables.get());
        }
        metadataRepository.saveTaskStatus(progress);

        return tables;
    }

    /**
     * 增量运行流程
     */
    private List<TableMetadata> executeIncrementalRun(SyncProgress progress) throws Exception {
        // 根据当前配置读取本轮要同步数据的表。
        List<TableMetadata> tables = ddlSyncService.loadSynchronizedTables();
        progress.setTotalTables(tables.size());
        metadataRepository.saveTaskStatus(progress);

        log.info(">>> 阶段: 增量数据同步");
        progress.setCurrentPhase(SyncPhase.INCREMENTAL_SYNC);
        progress.setCompletedTables(0);
        metadataRepository.saveTaskStatus(progress);

        IncrementalSyncService.IncrementalSyncResult result =
                incrementalSyncService.incrementalSync(tables);

        progress.setIncrementalInserted(result.totalInserted);
        progress.setIncrementalUpdated(result.totalUpdated);
        progress.setCompletedTables(tables.size());
        metadataRepository.saveTaskStatus(progress);

        return tables;
    }

    /**
     * 数据核对流程
     */
    private void executeDataCheck(SyncProgress progress, List<TableMetadata> tables) throws Exception {
        log.info(">>> 阶段: 数据核对");
        progress.setCurrentPhase(SyncPhase.DATA_CHECK);
        progress.setCompletedTables(0);
        metadataRepository.saveTaskStatus(progress);

        DataCheckService.DataCheckResult result = dataCheckService.checkData(tables);

        progress.setCheckDiffsFound(result.totalDiffsFound);
        progress.setCheckDiffsFixed(result.totalDiffsFixed);
        progress.setCompletedTables(tables.size());
        metadataRepository.saveTaskStatus(progress);
    }

    /**
     * 获取当前同步状态
     */
    public SyncProgress getCurrentStatus() {
        SyncProgress current = currentProgress.get();

        if (current == null) {
            // 如果没有当前任务，尝试从数据库加载最新的
            return metadataRepository.getLatestTaskStatus()
                    .orElse(SyncProgress.builder()
                            .taskId("NONE")
                            .status(SyncStatus.IDLE)
                            .build());
        }

        return current;
    }

    /**
     * 检查是否有任务在运行
     */
    public boolean isRunning() {
        SyncProgress current = currentProgress.get();
        return current != null && current.getStatus() == SyncStatus.RUNNING;
    }

    /**
     * 重置同步元数据（清空 H2 数据库）
     * 下次启动将执行全量同步
     */
    public synchronized void resetMetadata() {
        // 再次检查是否有任务在运行
        if (isRunning() || (targetDialect.requiresCompleteSync() && incrementalCycleRunning)) {
            throw new IllegalStateException("有同步任务正在运行，无法重置元数据");
        }

        log.info("开始清空同步元数据...");

        // 停止自动增量同步（如果正在运行）
        stopAutoIncremental();

        // 清空所有元数据表
        metadataRepository.clearAllMetadata();

        // 清空当前进度
        currentProgress.set(null);

        log.info("同步元数据已清空，下次启动将执行全量同步");
    }

    /**
     * 启动自动增量同步循环
     * 注意：此方法可以被手动调用，不受 enabled 配置限制
     * enabled 配置只控制同步完成后是否自动启动循环
     */
    public synchronized void startAutoIncremental() {
        startAutoIncremental(0);
    }

    private synchronized void startAutoIncremental(int initialDelaySeconds) {
        if (targetDialect.requiresCompleteSync()
                && (isRunning() || incrementalCycleRunning || !metadataRepository.hasCompletedFullSync(targetKey()))) {
            throw new IllegalStateException("首次全量同步完成后才能启动自动增量同步");
        }
        if (autoIncrementalRunning.get()) {
            log.warn("自动增量同步已经在运行中");
            return;
        }

        autoIncrementalRunning.set(true);
        log.info("启动自动增量同步循环，间隔: {} 秒", autoIncrementalConfig.getIntervalSeconds());

        scheduleNextIncremental(initialDelaySeconds);
    }

    /**
     * 停止自动增量同步循环
     */
    public synchronized void stopAutoIncremental() {
        if (!autoIncrementalRunning.get()) {
            log.info("自动增量同步未在运行");
            return;
        }

        log.info("停止自动增量同步循环");
        autoIncrementalRunning.set(false);

        if (autoIncrementalTask != null && !autoIncrementalTask.isDone()) {
            autoIncrementalTask.cancel(false);
            autoIncrementalTask = null;
        }
    }

    /**
     * 调度下一次增量同步
     */
    private synchronized void scheduleNextIncremental(int delaySeconds) {
        if (!autoIncrementalRunning.get()) {
            log.info("自动增量同步已停止，不再调度新任务");
            return;
        }

        autoIncrementalTask = taskScheduler.schedule(
                this::executeIncrementalCycle,
                java.time.Instant.now().plusSeconds(delaySeconds)
        );
    }

    /**
     * 执行一轮增量同步循环
     */
    private void executeIncrementalCycle() {
        synchronized (this) {
            if (!autoIncrementalRunning.get()) {
                log.info("自动增量同步已停止");
                return;
            }
            incrementalCycleRunning = true;
        }

        log.info("========================================");
        log.info("开始自动增量同步循环");
        log.info("========================================");

        LocalDateTime cycleStartTime = LocalDateTime.now();
        int nextDelay = autoIncrementalConfig.getIntervalSeconds();

        try {
            // 1. 增量数据同步
            log.info(">>> 步骤 1: 增量数据同步");
            List<TableMetadata> tables = ddlSyncService.loadSynchronizedTables();
            IncrementalSyncService.IncrementalSyncResult syncResult =
                    incrementalSyncService.incrementalSync(tables);

            log.info("增量同步完成 - 新增: {}, 更新: {}",
                    syncResult.totalInserted, syncResult.totalUpdated);

            // 2. 数据核对（如果启用）
            if (autoIncrementalConfig.isEnableDataCheck()) {
                log.info(">>> 步骤 2: 数据核对");
                DataCheckService.DataCheckResult checkResult = dataCheckService.checkData(tables);
                log.info("数据核对完成 - 发现差异: {}, 已修复: {}",
                        checkResult.totalDiffsFound, checkResult.totalDiffsFixed);
            }

            // 3. 调整自增列序列（本轮写入带着源数据的 id，序列不会随之推进）
            dataSyncService.adjustSequences(tables);

            lastIncrementalTime = LocalDateTime.now();
            long cycleDuration = Duration.between(cycleStartTime, lastIncrementalTime).getSeconds();

            log.info("========================================");
            log.info("自动增量同步循环完成，耗时: {} 秒", cycleDuration);
            log.info("下一轮将在 {} 秒后开始", autoIncrementalConfig.getIntervalSeconds());
            log.info("========================================");

        } catch (Exception e) {
            log.error("自动增量同步循环执行失败", e);

            // 失败后等待更长时间再重试（避免错误风暴）
            nextDelay = Math.max(60, nextDelay);
            log.info("将在 {} 秒后重试", nextDelay);
        } finally {
            synchronized (this) {
                incrementalCycleRunning = false;
                scheduleNextIncremental(nextDelay);
            }
        }
    }

    private String targetKey() {
        String source = syncProperties.getSource().getUrl().split("\\?", 2)[0];
        String target = syncProperties.getTarget().getUrl().split("\\?", 2)[0];
        // 保留同名模式已登记的 H2 同步标识。
        String setup = String.join("\n", source, syncProperties.getSource().getUsername(), target,
                syncProperties.getTarget().getUsername()) + "\n";
        return DigestUtils.md5DigestAsHex(setup.getBytes(StandardCharsets.UTF_8));
    }

    /**
     * 获取自动增量同步状态
     */
    public AutoIncrementalStatus getAutoIncrementalStatus() {
        return AutoIncrementalStatus.builder()
                .enabled(autoIncrementalConfig.isEnabled())
                .running(autoIncrementalRunning.get())
                .intervalSeconds(autoIncrementalConfig.getIntervalSeconds())
                .lastIncrementalTime(lastIncrementalTime)
                .nextScheduledTime(autoIncrementalTask != null && !autoIncrementalTask.isDone()
                        ? lastIncrementalTime != null
                        ? lastIncrementalTime.plusSeconds(autoIncrementalConfig.getIntervalSeconds())
                        : null
                        : null)
                .build();
    }

    /**
     * 自动增量同步状态
     */
    @lombok.Builder
    @lombok.Data
    public static class AutoIncrementalStatus {
        private boolean enabled;
        private boolean running;
        private int intervalSeconds;
        private LocalDateTime lastIncrementalTime;
        private LocalDateTime nextScheduledTime;
    }
}
