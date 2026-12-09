package com.sync.mysql2pgsql.config;

import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;

import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.Statement;

/**
 * 连接池大小计算器
 * 动态检测数据库可用连接数，避免连接池超时
 */
@Slf4j
@Component
public class ConnectionPoolCalculator {

    private static final int MIN_POOL_SIZE = 5;          // 最小连接池大小
    private static final int MAX_POOL_SIZE = 1000;       // 安全上限（防止异常值，实际很少达到）

    /**
     * 计算 MySQL 数据源的推荐连接池大小
     *
     * @param dataSource DataSource 实例
     * @param reservedConnections 预留连接数（为其他应用保留）
     * @return 推荐的连接池大小
     */
    public int calculateMySQLPoolSize(DataSource dataSource, int reservedConnections) {
        try (Connection conn = dataSource.getConnection();
             Statement stmt = conn.createStatement()) {

            // 查询最大连接数
            int maxConnections = 0;
            try (ResultSet rs = stmt.executeQuery("SHOW VARIABLES LIKE 'max_connections'")) {
                if (rs.next()) {
                    maxConnections = rs.getInt(2);
                }
            }

            // 查询当前连接数
            int currentConnections = 0;
            try (ResultSet rs = stmt.executeQuery("SHOW STATUS LIKE 'Threads_connected'")) {
                if (rs.next()) {
                    currentConnections = rs.getInt(2);
                }
            }

            int available = maxConnections - currentConnections - reservedConnections;
            int recommended = Math.max(MIN_POOL_SIZE, Math.min(available, MAX_POOL_SIZE));

            log.info("MySQL 连接数检测: 最大={}, 当前={}, 预留={}, 可用={}, 推荐连接池大小={}",
                    maxConnections, currentConnections, reservedConnections, available, recommended);

            return recommended;

        } catch (Exception e) {
            log.warn("无法检测 MySQL 连接数，使用默认值: {}", MIN_POOL_SIZE, e);
            return MIN_POOL_SIZE;
        }
    }

    /**
     * 计算 PostgreSQL 数据源的推荐连接池大小
     *
     * @param dataSource DataSource 实例
     * @param reservedConnections 预留连接数（为其他应用保留）
     * @return 推荐的连接池大小
     */
    public int calculatePostgreSQLPoolSize(DataSource dataSource, int reservedConnections) {
        try (Connection conn = dataSource.getConnection();
             Statement stmt = conn.createStatement()) {

            // 查询最大连接数
            int maxConnections = 0;
            try (ResultSet rs = stmt.executeQuery("SHOW max_connections")) {
                if (rs.next()) {
                    maxConnections = rs.getInt(1);
                }
            }

            // 查询当前连接数
            int currentConnections = 0;
            try (ResultSet rs = stmt.executeQuery("SELECT count(*) FROM pg_stat_activity")) {
                if (rs.next()) {
                    currentConnections = rs.getInt(1);
                }
            }

            int available = maxConnections - currentConnections - reservedConnections;
            int recommended = Math.max(MIN_POOL_SIZE, Math.min(available, MAX_POOL_SIZE));

            log.info("PostgreSQL 连接数检测: 最大={}, 当前={}, 预留={}, 可用={}, 推荐连接池大小={}",
                    maxConnections, currentConnections, reservedConnections, available, recommended);

            return recommended;

        } catch (Exception e) {
            log.warn("无法检测 PostgreSQL 连接数，使用默认值: {}", MIN_POOL_SIZE, e);
            return MIN_POOL_SIZE;
        }
    }

    /**
     * 计算最终推荐的连接池大小（取两个数据源的最小值）
     *
     * @param sourceDataSource 源数据源
     * @param targetDataSource 目标数据源
     * @param sourceReserved 源数据库预留连接数
     * @param targetReserved 目标数据库预留连接数
     * @return 推荐的连接池大小
     */
    public int calculateRecommendedPoolSize(DataSource sourceDataSource, DataSource targetDataSource,
                                           int sourceReserved, int targetReserved) {
        int sourcePoolSize = calculateMySQLPoolSize(sourceDataSource, sourceReserved);
        int targetPoolSize = calculatePostgreSQLPoolSize(targetDataSource, targetReserved);

        // 取较小的值，确保两边都不会超限
        int recommended = Math.min(sourcePoolSize, targetPoolSize);

        log.info("综合推荐连接池大小: {} (MySQL: {}, PostgreSQL: {})",
                recommended, sourcePoolSize, targetPoolSize);

        return recommended;
    }
}
