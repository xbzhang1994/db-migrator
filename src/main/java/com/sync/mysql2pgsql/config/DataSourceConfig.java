package com.sync.mysql2pgsql.config;

import com.sync.mysql2pgsql.dialect.TargetDatabaseDialect;
import com.sync.mysql2pgsql.repository.MetadataRepository;
import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.boot.jdbc.DataSourceBuilder;
import org.springframework.boot.sql.init.dependency.DependsOnDatabaseInitialization;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Primary;
import org.springframework.jdbc.core.JdbcTemplate;

import javax.sql.DataSource;
import java.sql.SQLException;

@Slf4j
@Configuration
@RequiredArgsConstructor
public class DataSourceConfig {

    private final SyncProperties syncProperties;
    private final ConnectionPoolCalculator poolCalculator;
    private final TargetDatabaseDialect targetDialect;

    @Bean(name = "h2DataSource")
    @Primary
    public DataSource h2DataSource() {
        String metadataUrl = "jdbc:h2:file:./data/sync-meta;AUTO_SERVER=TRUE";
        if ("kingbase".equalsIgnoreCase(syncProperties.getTarget().getType())) {
            metadataUrl = syncProperties.getKingbase().getMetadataUrl();
        } else if (syncProperties.usesPostgreSqlKdts()) {
            metadataUrl = syncProperties.getPostgresql().getMetadataUrl();
        }
        return DataSourceBuilder.create()
                .url(metadataUrl)
                .driverClassName("org.h2.Driver")
                .username("sa")
                .password("")
                .build();
    }

    @Bean
    @Primary
    public JdbcTemplate jdbcTemplate(DataSource h2DataSource) {
        return new JdbcTemplate(h2DataSource);
    }

    /**
     * MySQL 源数据库连接池（动态检测可用连接数）
     */
    @Bean(name = "sourceDataSource")
    public DataSource sourceDataSource() {
        SyncProperties.DataSourceProperties props = syncProperties.getSource();
        SyncProperties.HikariProperties hikari = props.getHikari();

        HikariConfig config = new HikariConfig();

        // 基础配置
        config.setJdbcUrl(syncProperties.sourceJdbcUrl());
        config.setUsername(props.getUsername());
        config.setPassword(props.getPassword());
        config.setDriverClassName(props.getDriverClassName());
        config.setPoolName("MySQL-Source-Pool");

        // 先用较小的初始连接池创建数据源（用于检测）
        config.setMaximumPoolSize(5);
        config.setMinimumIdle(2);

        // 超时配置（关键！防止连接超时关闭）
        config.setConnectionTimeout(hikari.getConnectionTimeout());
        config.setIdleTimeout(hikari.getIdleTimeout());
        config.setMaxLifetime(hikari.getMaxLifetime());
        config.setKeepaliveTime(hikari.getKeepaliveTime());

        // 连接测试配置
        config.setConnectionTestQuery("SELECT 1");

        HikariDataSource dataSource = new HikariDataSource(config);

        // 动态检测并调整连接池大小
        try {
            int recommendedSize = poolCalculator.calculateMySQLPoolSize(dataSource, hikari.getReservedConnections());
            dataSource.setMaximumPoolSize(recommendedSize);
            dataSource.setMinimumIdle(Math.max(2, recommendedSize / 3));

            log.info("MySQL 源数据库连接池已调整: maxPoolSize={}, minIdle={}, reservedConnections={}, connectionTimeout={}ms, idleTimeout={}ms, maxLifetime={}ms, keepaliveTime={}ms",
                    recommendedSize, dataSource.getMinimumIdle(), hikari.getReservedConnections(),
                    hikari.getConnectionTimeout(), hikari.getIdleTimeout(),
                    hikari.getMaxLifetime(), hikari.getKeepaliveTime());
        } catch (Exception e) {
            log.warn("动态调整 MySQL 连接池失败，使用默认配置", e);
        }

        return dataSource;
    }

    /**
     * PostgreSQL/人大金仓 目标数据库连接池（动态检测可用连接数）
     */
    @Bean(name = "targetDataSource")
    @DependsOnDatabaseInitialization
    public DataSource targetDataSource(MetadataRepository metadataRepository) throws SQLException {
        SyncProperties.DataSourceProperties props = syncProperties.getTarget();
        SyncProperties.HikariProperties hikari = props.getHikari();

        HikariConfig config = new HikariConfig();

        targetDialect.prepareTargetDatabase(syncProperties, metadataRepository::hasSyncState);
        config.setJdbcUrl(props.getUrl());
        config.setUsername(props.getUsername());
        config.setPassword(props.getPassword());
        config.setDriverClassName(props.getDriverClassName());

        // 使用方言提供的连接初始化 SQL
        String connectionInitSql = targetDialect.getConnectionInitSql();
        if (connectionInitSql != null && !connectionInitSql.isEmpty()) {
            config.setConnectionInitSql(connectionInitSql);
            log.info("目标数据库连接初始化 SQL: {}", connectionInitSql);
        }

        // 根据数据库类型设置连接池名称
        String dbType = syncProperties.getTarget().getType();
        if (dbType != null && !dbType.isEmpty()) {
            config.setPoolName(dbType.substring(0, 1).toUpperCase() + dbType.substring(1) + "-Target-Pool");
        } else {
            config.setPoolName("Target-Pool");
        }

        // 先用较小的初始连接池创建数据源（用于检测）
        config.setMaximumPoolSize(5);
        config.setMinimumIdle(2);

        // 超时配置（关键！防止连接超时关闭）
        config.setConnectionTimeout(hikari.getConnectionTimeout());
        config.setIdleTimeout(hikari.getIdleTimeout());
        config.setMaxLifetime(hikari.getMaxLifetime());
        config.setKeepaliveTime(hikari.getKeepaliveTime());

        // 连接测试配置（PostgreSQL/Kingbase 通用）
        config.setConnectionTestQuery("SELECT 1");

        HikariDataSource dataSource = new HikariDataSource(config);

        // 动态检测并调整连接池大小
        try {
            int recommendedSize = poolCalculator.calculatePostgreSQLPoolSize(dataSource, hikari.getReservedConnections());
            dataSource.setMaximumPoolSize(recommendedSize);
            dataSource.setMinimumIdle(Math.max(2, recommendedSize / 3));

            log.info("{} 目标数据库连接池已调整: maxPoolSize={}, minIdle={}, reservedConnections={}, connectionTimeout={}ms, idleTimeout={}ms, maxLifetime={}ms, keepaliveTime={}ms",
                    dbType, recommendedSize, dataSource.getMinimumIdle(), hikari.getReservedConnections(),
                    hikari.getConnectionTimeout(), hikari.getIdleTimeout(),
                    hikari.getMaxLifetime(), hikari.getKeepaliveTime());
        } catch (Exception e) {
            log.warn("动态调整 {} 连接池失败，使用默认配置", dbType, e);
        }

        return dataSource;
    }
}
