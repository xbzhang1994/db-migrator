package com.sync.mysql2pgsql.config;

import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.scheduling.TaskScheduler;
import org.springframework.scheduling.concurrent.ThreadPoolTaskScheduler;

/**
 * 定时任务调度配置
 */
@Configuration
public class SchedulingConfig {

    /**
     * 创建 TaskScheduler Bean
     * 用于自动增量同步循环的调度
     */
    @Bean
    public TaskScheduler taskScheduler() {
        ThreadPoolTaskScheduler scheduler = new ThreadPoolTaskScheduler();
        scheduler.setPoolSize(2);  // 线程池大小（1个用于自动增量循环就够了，预留1个）
        scheduler.setThreadNamePrefix("auto-incremental-");
        scheduler.setWaitForTasksToCompleteOnShutdown(true);  // 关闭时等待任务完成
        scheduler.setAwaitTerminationSeconds(10);  // 最多等待10秒
        scheduler.initialize();
        return scheduler;
    }
}
