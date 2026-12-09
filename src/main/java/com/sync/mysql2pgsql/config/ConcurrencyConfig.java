package com.sync.mysql2pgsql.config;

import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.DependsOn;

import javax.sql.DataSource;

/**
 * 并发控制配置
 * 根据数据库连接池大小确定最大并发任务数
 */
@Slf4j
@Configuration
public class ConcurrencyConfig {

    /**
     * 推荐的最大并发任务数
     * 基于源数据库和目标数据库的连接池大小计算
     *
     * 按较小连接池的容量减去 5 计算，最少允许一个同步任务。
     */
    @Bean
    @DependsOn({"sourceDataSource", "targetDataSource"})
    public Integer maxConcurrency(
            @Qualifier("sourceDataSource") DataSource sourceDataSource,
            @Qualifier("targetDataSource") DataSource targetDataSource) {

        // 直接从 HikariDataSource 读取已配置的连接池大小
        com.zaxxer.hikari.HikariDataSource sourceHikari =
                (com.zaxxer.hikari.HikariDataSource) sourceDataSource;
        com.zaxxer.hikari.HikariDataSource targetHikari =
                (com.zaxxer.hikari.HikariDataSource) targetDataSource;

        int sourcePoolSize = sourceHikari.getMaximumPoolSize();
        int targetPoolSize = targetHikari.getMaximumPoolSize();

        int poolLimit = Math.min(sourcePoolSize, targetPoolSize);
        int maxConcurrency = Math.max(1, poolLimit - 5);

        log.info("========================================");
        log.info("并发控制配置: 最大并发任务数 = {}", maxConcurrency);
        log.info("基于: 源连接池={}, 目标连接池={}, 保留={}", sourcePoolSize, targetPoolSize, poolLimit - maxConcurrency);
        log.info("========================================");

        return maxConcurrency;
    }
}
