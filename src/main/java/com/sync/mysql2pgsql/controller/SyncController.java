package com.sync.mysql2pgsql.controller;

import com.sync.mysql2pgsql.model.SyncProgress;
import com.sync.mysql2pgsql.service.SyncOrchestrator;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.util.HashMap;
import java.util.Map;

@Slf4j
@RestController
@RequestMapping("/api/sync")
@RequiredArgsConstructor
public class SyncController {

    private final SyncOrchestrator syncOrchestrator;

    /**
     * 启动同步任务
     * POST /api/sync/start
     */
    @PostMapping("/start")
    public ResponseEntity<Map<String, Object>> startSync() {
        log.info("收到同步启动请求");

        Map<String, Object> response = new HashMap<>();

        try {
            // 检查是否已有任务在运行
            if (syncOrchestrator.isRunning()) {
                response.put("success", false);
                response.put("message", "同步任务已在运行中，请等待当前任务完成");
                return ResponseEntity.badRequest().body(response);
            }

            // 启动同步
            syncOrchestrator.startSync();

            response.put("success", true);
            response.put("message", "同步任务已启动，请通过 /api/sync/status 查询进度");

            return ResponseEntity.ok(response);

        } catch (Exception e) {
            log.error("启动同步失败", e);
            response.put("success", false);
            response.put("message", "启动同步失败: " + e.getMessage());
            return ResponseEntity.internalServerError().body(response);
        }
    }

    /**
     * 查询同步状态
     * GET /api/sync/status
     */
    @GetMapping("/status")
    public ResponseEntity<Map<String, Object>> getStatus() {
        try {
            SyncProgress progress = syncOrchestrator.getCurrentStatus();

            Map<String, Object> response = new HashMap<>();
            response.put("taskId", progress.getTaskId());
            response.put("status", progress.getStatus().name());
            response.put("currentPhase", progress.getCurrentPhase() != null ?
                    progress.getCurrentPhase().name() : null);

            // 进度信息
            Map<String, Object> progressInfo = new HashMap<>();
            progressInfo.put("totalTables", progress.getTotalTables());
            progressInfo.put("completedTables", progress.getCompletedTables());
            progressInfo.put("currentTable", progress.getCurrentTable());
            response.put("progress", progressInfo);

            // 统计信息
            Map<String, Object> statistics = new HashMap<>();
            statistics.put("incrementalInserted", progress.getIncrementalInserted());
            statistics.put("incrementalUpdated", progress.getIncrementalUpdated());
            statistics.put("checkDiffsFound", progress.getCheckDiffsFound());
            statistics.put("checkDiffsFixed", progress.getCheckDiffsFixed());
            response.put("statistics", statistics);

            // 时间信息
            response.put("startTime", progress.getStartTime());
            response.put("endTime", progress.getEndTime());

            // 错误信息
            if (progress.getErrorMessage() != null) {
                response.put("errorMessage", progress.getErrorMessage());
            }

            return ResponseEntity.ok(response);

        } catch (Exception e) {
            log.error("查询状态失败", e);
            Map<String, Object> response = new HashMap<>();
            response.put("success", false);
            response.put("message", "查询状态失败: " + e.getMessage());
            return ResponseEntity.internalServerError().body(response);
        }
    }

    /**
     * 重置同步元数据（清空 H2 数据库，下次启动将执行全量同步）
     * POST /api/sync/reset
     */
    @PostMapping("/reset")
    public ResponseEntity<Map<String, Object>> resetSync() {
        log.info("收到重置同步元数据请求");

        Map<String, Object> response = new HashMap<>();

        try {
            // 检查是否有任务在运行
            if (syncOrchestrator.isRunning()) {
                response.put("success", false);
                response.put("message", "有同步任务正在运行，无法重置。请先等待任务完成");
                return ResponseEntity.badRequest().body(response);
            }

            // 清空元数据
            syncOrchestrator.resetMetadata();

            response.put("success", true);
            response.put("message", "同步元数据已清空，下次启动将执行全量同步");

            return ResponseEntity.ok(response);

        } catch (Exception e) {
            log.error("重置同步元数据失败", e);
            response.put("success", false);
            response.put("message", "重置失败: " + e.getMessage());
            return ResponseEntity.internalServerError().body(response);
        }
    }

    /**
     * 启动自动增量同步循环
     * POST /api/sync/auto-incremental/start
     */
    @PostMapping("/auto-incremental/start")
    public ResponseEntity<Map<String, Object>> startAutoIncremental() {
        log.info("收到启动自动增量同步请求");

        Map<String, Object> response = new HashMap<>();

        try {
            syncOrchestrator.startAutoIncremental();

            response.put("success", true);
            response.put("message", "自动增量同步已启动");

            return ResponseEntity.ok(response);

        } catch (Exception e) {
            log.error("启动自动增量同步失败", e);
            response.put("success", false);
            response.put("message", "启动失败: " + e.getMessage());
            return ResponseEntity.internalServerError().body(response);
        }
    }

    /**
     * 停止自动增量同步循环
     * POST /api/sync/auto-incremental/stop
     */
    @PostMapping("/auto-incremental/stop")
    public ResponseEntity<Map<String, Object>> stopAutoIncremental() {
        log.info("收到停止自动增量同步请求");

        Map<String, Object> response = new HashMap<>();

        try {
            syncOrchestrator.stopAutoIncremental();

            response.put("success", true);
            response.put("message", "自动增量同步已停止");

            return ResponseEntity.ok(response);

        } catch (Exception e) {
            log.error("停止自动增量同步失败", e);
            response.put("success", false);
            response.put("message", "停止失败: " + e.getMessage());
            return ResponseEntity.internalServerError().body(response);
        }
    }

    /**
     * 查询自动增量同步状态
     * GET /api/sync/auto-incremental/status
     */
    @GetMapping("/auto-incremental/status")
    public ResponseEntity<SyncOrchestrator.AutoIncrementalStatus> getAutoIncrementalStatus() {
        try {
            SyncOrchestrator.AutoIncrementalStatus status = syncOrchestrator.getAutoIncrementalStatus();
            return ResponseEntity.ok(status);

        } catch (Exception e) {
            log.error("查询自动增量同步状态失败", e);
            return ResponseEntity.internalServerError().build();
        }
    }

    /**
     * 健康检查
     * GET /api/sync/health
     */
    @GetMapping("/health")
    public ResponseEntity<Map<String, String>> health() {
        Map<String, String> response = new HashMap<>();
        response.put("status", "UP");
        response.put("service", "mysql2pgsql");
        return ResponseEntity.ok(response);
    }
}
