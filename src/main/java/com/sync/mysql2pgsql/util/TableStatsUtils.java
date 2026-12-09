package com.sync.mysql2pgsql.util;

import lombok.extern.slf4j.Slf4j;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;

/**
 * 表统计信息工具类
 */
@Slf4j
public class TableStatsUtils {

    /**
     * 查询表的平均行大小（字节）
     * 通过 information_schema.TABLES 获取表的数据大小和行数，计算平均行大小
     *
     * @param conn MySQL 连接
     * @param tableName 完整表名（格式：database.table）
     * @return 平均行大小（字节），失败返回 -1
     */
    public static long getAverageRowSize(Connection conn, String tableName) {
        // 解析数据库名和表名
        String[] parts = tableName.split("\\.");
        if (parts.length != 2) {
            log.warn("表名格式不正确: {}, 无法查询行大小", tableName);
            return -1;
        }

        String dbName = parts[0];
        String tblName = parts[1];

        String sql = "SELECT " +
                     "  TABLE_ROWS, " +
                     "  DATA_LENGTH, " +
                     "  AVG_ROW_LENGTH " +
                     "FROM information_schema.TABLES " +
                     "WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ?";

        try (PreparedStatement stmt = conn.prepareStatement(sql)) {
            stmt.setString(1, dbName);
            stmt.setString(2, tblName);

            try (ResultSet rs = stmt.executeQuery()) {
                if (rs.next()) {
                    long tableRows = rs.getLong("TABLE_ROWS");
                    long dataLength = rs.getLong("DATA_LENGTH");
                    long avgRowLength = rs.getLong("AVG_ROW_LENGTH");

                    log.debug("表 {} 统计信息 - 行数: {}, 数据大小: {} bytes, 平均行大小: {} bytes",
                             tableName, tableRows, dataLength, avgRowLength);

                    // 优先使用 information_schema 提供的平均行长度
                    if (avgRowLength > 0) {
                        return avgRowLength;
                    }

                    // 如果没有平均行长度，自己计算
                    if (tableRows > 0 && dataLength > 0) {
                        return dataLength / tableRows;
                    }

                    // 表为空或无统计信息
                    log.warn("表 {} 无有效统计信息", tableName);
                    return -1;
                }
            }
        } catch (Exception e) {
            log.warn("查询表 {} 行大小失败: {}", tableName, e.getMessage());
        }

        return -1;
    }

    /**
     * 根据平均行大小动态计算分页大小
     * 行越宽，每批次读取的行数越少，避免内存溢出
     *
     * @param avgRowSize 平均行大小（字节）
     * @return 建议的分页大小（行数）
     */
    public static int calculatePageSize(long avgRowSize) {
        if (avgRowSize < 0) {
            // 查询失败，使用默认值
            return 5000;
        } else if (avgRowSize < 1024) {
            // 小于 1KB/行
            return 5000;
        } else if (avgRowSize < 10 * 1024) {
            // 1-10KB/行
            return 1000;
        } else if (avgRowSize < 50 * 1024) {
            // 10-50KB/行
            return 200;
        } else if (avgRowSize < 100 * 1024) {
            // 50-100KB/行
            return 100;
        } else {
            // > 100KB/行
            return 50;
        }
    }
}
