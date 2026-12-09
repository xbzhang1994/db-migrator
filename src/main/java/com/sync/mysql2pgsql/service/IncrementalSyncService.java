package com.sync.mysql2pgsql.service;

import com.sync.mysql2pgsql.config.SyncProperties;
import com.sync.mysql2pgsql.dialect.TargetDatabaseDialect;
import com.sync.mysql2pgsql.model.TableMetadata;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;

import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicInteger;

@Slf4j
@Service
public class IncrementalSyncService {

    private final DataSyncService dataSyncService;
    private final SyncProperties syncProperties;
    private final TargetDatabaseDialect targetDialect;
    private final int maxConcurrency;

    public IncrementalSyncService(DataSyncService dataSyncService, SyncProperties syncProperties,
                                  TargetDatabaseDialect targetDialect, Integer maxConcurrency) {
        this.dataSyncService = dataSyncService;
        this.syncProperties = syncProperties;
        this.targetDialect = targetDialect;
        this.maxConcurrency = maxConcurrency;
    }

    /**
     * 根据已保存的主键进度同步数据。无主键表按配置执行全量重载。
     */
    public IncrementalSyncResult incrementalSync(List<TableMetadata> tables) {
        boolean reloadWithoutKey = syncProperties.getSettings().isTruncateNoPkTables();
        List<TableMetadata> eligibleTables = tables.stream()
                .filter(table -> table.isHasPrimaryKey() || reloadWithoutKey)
                .toList();
        log.info("开始增量数据同步，共 {} 个表，跳过 {} 个未启用重载的无主键表",
                eligibleTables.size(), tables.size() - eligibleTables.size());
        DataSyncService.TableWriteOrder writeOrder = dataSyncService.orderTableWrites(eligibleTables);

        AtomicInteger totalInserted = new AtomicInteger();
        AtomicInteger totalUpdated = new AtomicInteger();
        AtomicInteger completedCount = new AtomicInteger();

        try (ExecutorService executor = Executors.newFixedThreadPool(maxConcurrency)) {
            writeOrder.execute(executor, eligibleTables, table -> () -> {
                try {
                    DataSyncService.TableSyncResult result = dataSyncService.syncTableChanges(table);
                    if (result.fullPrimaryKeyScan()) {
                        totalUpdated.addAndGet((int) result.totalRows());
                    } else {
                        totalInserted.addAndGet((int) result.totalRows());
                    }
                    log.info("增量同步进度: {}/{} - 完成表 {}，读取 {} 行",
                            completedCount.incrementAndGet(), eligibleTables.size(),
                            table.getFullSourceName(), result.totalRows());
                } catch (Exception e) {
                    log.error("增量同步表失败: {}", table.getFullSourceName(), e);
                    if (targetDialect.requiresCompleteSync()) {
                        throw e;
                    }
                }
                return null;
            }, error -> {
                if (targetDialect.requiresCompleteSync()) {
                    throw new IllegalStateException("增量数据同步失败", error.getCause());
                }
                log.error("等待增量同步任务完成时出错", error);
            });
        }

        log.info("增量数据同步完成，总计新增: {}, 更新: {}", totalInserted.get(), totalUpdated.get());
        return new IncrementalSyncResult(totalInserted.get(), totalUpdated.get());
    }

    public static class IncrementalSyncResult {
        public final int totalInserted;
        public final int totalUpdated;

        public IncrementalSyncResult(int totalInserted, int totalUpdated) {
            this.totalInserted = totalInserted;
            this.totalUpdated = totalUpdated;
        }
    }
}
