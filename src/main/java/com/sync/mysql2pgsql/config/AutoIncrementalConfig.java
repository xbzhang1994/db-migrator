package com.sync.mysql2pgsql.config;

import lombok.Data;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.context.annotation.Configuration;

/**
 * 自动增量同步配置
 */
@Data
@Configuration
@ConfigurationProperties(prefix = "sync.auto-incremental")
public class AutoIncrementalConfig {

    /**
     * 是否启用自动增量同步
     * 默认：false（需要手动启用）
     */
    private boolean enabled = false;

    /**
     * 增量同步间隔时间（秒）
     * 默认：300 秒（5 分钟）
     */
    private int intervalSeconds = 300;

    /**
     * 首次全量同步后，延迟多久开始第一次增量同步（秒）
     * 默认：60 秒（给数据库一点缓冲时间）
     */
    private int initialDelaySeconds = 60;

    /**
     * 是否在增量同步后执行数据检查
     * 默认：true
     */
    private boolean enableDataCheck = true;
}
