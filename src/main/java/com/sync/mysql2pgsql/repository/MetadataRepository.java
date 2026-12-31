package com.sync.mysql2pgsql.repository;

import com.sync.mysql2pgsql.model.SyncProgress;
import com.sync.mysql2pgsql.model.TableMetadata;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.annotation.Transactional;

import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.LocalDateTime;
import java.util.List;
import java.util.Optional;

@Slf4j
@Repository
@RequiredArgsConstructor
public class MetadataRepository {

    private final JdbcTemplate jdbcTemplate;

    /**
     * 保存或更新表元数据
     */
    public void saveTableMetadata(TableMetadata table) {
        String sql = """
            MERGE INTO sync_table_metadata (source_database, source_table, target_schema, target_table,
                                             has_primary_key, primary_key_column, last_sync_id, updated_at)
            KEY (source_database, source_table)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?)
            """;

        jdbcTemplate.update(sql,
                table.getSourceDatabase(),
                table.getSourceTable(),
                table.getTargetSchema(),
                table.getTargetTable(),
                table.isHasPrimaryKey(),
                table.getPrimaryKeyColumn(),
                table.getLastSyncId(),
                LocalDateTime.now());
    }

    /**
     * 获取表元数据
     */
    public Optional<TableMetadata> getTableMetadata(String sourceDb, String sourceTable) {
        String sql = """
            SELECT source_database, source_table, target_schema, target_table,
                   has_primary_key, primary_key_column, last_sync_id
            FROM sync_table_metadata
            WHERE source_database = ? AND source_table = ?
            """;

        List<TableMetadata> results = jdbcTemplate.query(sql, this::mapTableMetadata, sourceDb, sourceTable);
        return results.isEmpty() ? Optional.empty() : Optional.of(results.get(0));
    }

    /**
     * 获取所有表元数据
     */
    public List<TableMetadata> getAllTableMetadata() {
        String sql = """
            SELECT source_database, source_table, target_schema, target_table,
                   has_primary_key, primary_key_column, last_sync_id
            FROM sync_table_metadata
            ORDER BY source_database, source_table
            """;

        return jdbcTemplate.query(sql, this::mapTableMetadata);
    }

    /**
     * 更新最后同步的ID
     */
    public void updateLastSyncId(String sourceDb, String sourceTable, Long lastSyncId) {
        String sql = """
            UPDATE sync_table_metadata
            SET last_sync_id = ?, last_sync_time = ?, updated_at = ?
            WHERE source_database = ? AND source_table = ?
            """;

        jdbcTemplate.update(sql, lastSyncId, LocalDateTime.now(), LocalDateTime.now(), sourceDb, sourceTable);
    }

    /**
     * 更新最后核对时间
     */
    public void updateLastCheckTime(String sourceDb, String sourceTable) {
        String sql = """
            UPDATE sync_table_metadata
            SET last_check_time = ?, updated_at = ?
            WHERE source_database = ? AND source_table = ?
            """;

        jdbcTemplate.update(sql, LocalDateTime.now(), LocalDateTime.now(), sourceDb, sourceTable);
    }

    /**
     * 记录数据差异
     */
    public void logCheckDiff(String sourceDb, String sourceTable, String recordKey,
                             String fieldName, Object sourceValue, Object targetValue) {
        String sql = """
            INSERT INTO sync_check_diff_log (source_database, source_table, record_key,
                                              field_name, source_value, target_value, check_time)
            VALUES (?, ?, ?, ?, ?, ?, ?)
            """;

        jdbcTemplate.update(sql, sourceDb, sourceTable, recordKey, fieldName,
                sourceValue != null ? sourceValue.toString() : null,
                targetValue != null ? targetValue.toString() : null,
                LocalDateTime.now());
    }

    /**
     * 标记差异已修复
     */
    public void markDiffFixed(Long diffId) {
        String sql = "UPDATE sync_check_diff_log SET fixed = TRUE WHERE id = ?";
        jdbcTemplate.update(sql, diffId);
    }

    /**
     * 保存同步任务状态
     */
    public void saveTaskStatus(SyncProgress progress) {
        String sql = """
            MERGE INTO sync_task_status (task_id, status, current_phase, total_tables, completed_tables,
                                          current_table, incremental_inserted, incremental_updated,
                                          check_diffs_found, check_diffs_fixed, start_time, end_time,
                                          error_message, updated_at)
            KEY (task_id)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """;

        jdbcTemplate.update(sql,
                progress.getTaskId(),
                progress.getStatus().name(),
                progress.getCurrentPhase() != null ? progress.getCurrentPhase().name() : null,
                progress.getTotalTables(),
                progress.getCompletedTables(),
                progress.getCurrentTable(),
                progress.getIncrementalInserted(),
                progress.getIncrementalUpdated(),
                progress.getCheckDiffsFound(),
                progress.getCheckDiffsFixed(),
                progress.getStartTime(),
                progress.getEndTime(),
                progress.getErrorMessage(),
                LocalDateTime.now());
    }

    /** 仅在嵌入式 H2 启动时恢复中断记录。AUTO_SERVER 还存在远程会话时不能判定任务归属。 */
    public void recoverInterruptedTasks() {
        int recovered = jdbcTemplate.update("""
                UPDATE sync_task_status
                   SET status = 'FAILED', end_time = CURRENT_TIMESTAMP, updated_at = CURRENT_TIMESTAMP,
                       error_message = '上次进程退出时未保存任务终态，请核实同步结果'
                 WHERE status = 'RUNNING'
                   AND NOT EXISTS (SELECT 1 FROM INFORMATION_SCHEMA.SESSIONS
                                    WHERE SERVER IS NOT NULL OR CLIENT_ADDR IS NOT NULL)
                """);
        if (recovered > 0) {
            log.warn("启动时将 {} 条未保存终态的同步任务标为失败，请核实同步结果", recovered);
        }
    }

    /**
     * 获取最新的任务状态
     */
    public Optional<SyncProgress> getLatestTaskStatus() {
        String sql = """
            SELECT task_id, status, current_phase, total_tables, completed_tables, current_table,
                   incremental_inserted, incremental_updated, check_diffs_found, check_diffs_fixed,
                   start_time, end_time, error_message
            FROM sync_task_status
            ORDER BY created_at DESC
            LIMIT 1
            """;

        List<SyncProgress> results = jdbcTemplate.query(sql, this::mapSyncProgress);
        return results.isEmpty() ? Optional.empty() : Optional.of(results.get(0));
    }

    /**
     * 检查是否是首次运行
     */
    public boolean isFirstRun() {
        String sql = "SELECT COUNT(*) FROM sync_table_metadata";
        Integer count = jdbcTemplate.queryForObject(sql, Integer.class);
        return count == null || count == 0;
    }

    /** 新建空库前同时检查目标绑定和表进度，兼容只有表进度的旧版 H2。 */
    public boolean hasSyncState() {
        return Boolean.TRUE.equals(jdbcTemplate.queryForObject("""
                SELECT EXISTS (SELECT 1 FROM sync_completion)
                    OR EXISTS (SELECT 1 FROM sync_table_metadata)
                """, Boolean.class));
    }

    public void registerTarget(String targetKey) {
        jdbcTemplate.update("""
                MERGE INTO sync_completion AS state
                USING (VALUES (1, CAST(? AS VARCHAR(64)))) AS setup(id, target_key)
                ON state.id = setup.id
                WHEN NOT MATCHED THEN INSERT (id, target_key, full_sync_complete)
                    VALUES (setup.id, setup.target_key, FALSE)
                """, targetKey);
        String registered = jdbcTemplate.queryForObject("SELECT target_key FROM sync_completion WHERE id = 1", String.class);
        if (!targetKey.equals(registered)) {
            throw new IllegalStateException("当前同步元数据库已绑定其他端点或模式前缀，请设置独立的 sync.kingbase.metadata-url");
        }
    }

    public boolean hasCompletedFullSync(String targetKey) {
        return Boolean.TRUE.equals(jdbcTemplate.queryForObject("""
                SELECT EXISTS (SELECT 1 FROM sync_completion WHERE target_key = ? AND full_sync_complete)
                """, Boolean.class, targetKey));
    }

    public void completeFullSync(String targetKey) {
        jdbcTemplate.update("UPDATE sync_completion SET full_sync_complete = TRUE WHERE target_key = ?", targetKey);
    }

    private TableMetadata mapTableMetadata(ResultSet rs, int rowNum) throws SQLException {
        return TableMetadata.builder()
                .sourceDatabase(rs.getString("source_database"))
                .sourceTable(rs.getString("source_table"))
                .targetSchema(rs.getString("target_schema"))
                .targetTable(rs.getString("target_table"))
                .hasPrimaryKey(rs.getBoolean("has_primary_key"))
                .primaryKeyColumn(rs.getString("primary_key_column"))
                .lastSyncId(rs.getObject("last_sync_id", Long.class))
                .build();
    }

    private SyncProgress mapSyncProgress(ResultSet rs, int rowNum) throws SQLException {
        return SyncProgress.builder()
                .taskId(rs.getString("task_id"))
                .status(com.sync.mysql2pgsql.model.SyncStatus.valueOf(rs.getString("status")))
                .currentPhase(rs.getString("current_phase") != null ?
                        com.sync.mysql2pgsql.model.SyncPhase.valueOf(rs.getString("current_phase")) : null)
                .totalTables(rs.getInt("total_tables"))
                .completedTables(rs.getInt("completed_tables"))
                .currentTable(rs.getString("current_table"))
                .incrementalInserted(rs.getInt("incremental_inserted"))
                .incrementalUpdated(rs.getInt("incremental_updated"))
                .checkDiffsFound(rs.getInt("check_diffs_found"))
                .checkDiffsFixed(rs.getInt("check_diffs_fixed"))
                .startTime(rs.getTimestamp("start_time") != null ?
                        rs.getTimestamp("start_time").toLocalDateTime() : null)
                .endTime(rs.getTimestamp("end_time") != null ?
                        rs.getTimestamp("end_time").toLocalDateTime() : null)
                .errorMessage(rs.getString("error_message"))
                .build();
    }

    /**
     * 清空所有同步元数据（用于重置，下次启动将执行全量同步）
     */
    @Transactional
    public void clearAllMetadata() {
        log.info("开始清空同步元数据表...");
        jdbcTemplate.update("DELETE FROM sync_completion");

        // 清空表同步元数据
        int tableMetadataCount = jdbcTemplate.update("DELETE FROM sync_table_metadata");
        log.info("清空 sync_table_metadata: {} 条记录", tableMetadataCount);

        // 清空数据核对差异日志
        int diffLogCount = jdbcTemplate.update("DELETE FROM sync_check_diff_log");
        log.info("清空 sync_check_diff_log: {} 条记录", diffLogCount);

        // 清空同步任务状态
        int taskStatusCount = jdbcTemplate.update("DELETE FROM sync_task_status");
        log.info("清空 sync_task_status: {} 条记录", taskStatusCount);

        // 强制 H2 数据库同步到磁盘
        try {
            jdbcTemplate.execute("CHECKPOINT SYNC");
            log.info("H2 数据库已同步到磁盘");
        } catch (Exception e) {
            log.warn("H2 CHECKPOINT 失败（如果不是 H2 数据库可忽略）: {}", e.getMessage());
        }

        // 验证清空结果
        Integer verifyCount = jdbcTemplate.queryForObject(
            "SELECT COUNT(*) FROM sync_table_metadata", Integer.class);
        if (verifyCount != null && verifyCount > 0) {
            log.error("⚠️ 警告：元数据清空后仍有 {} 条记录！", verifyCount);
        } else {
            log.info("✅ 验证通过：元数据已完全清空");
        }

        log.info("同步元数据清空完成，共清空 {} 条记录",
                tableMetadataCount + diffLogCount + taskStatusCount);
    }
}
