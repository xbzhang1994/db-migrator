package com.sync.mysql2pgsql.model;

public enum SyncPhase {
    DDL_SYNC,           // DDL 同步
    FULL_SYNC,          // 全量同步
    INCREMENTAL_SYNC,   // 增量同步
    DATA_CHECK          // 数据核对
}
