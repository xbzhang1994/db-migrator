package com.sync.mysql2pgsql.model;

public enum SyncStatus {
    IDLE,           // 空闲
    RUNNING,        // 运行中
    COMPLETED,      // 完成
    FAILED          // 失败
}
