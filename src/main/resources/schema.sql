-- 表同步元数据
CREATE TABLE IF NOT EXISTS sync_table_metadata (
    id BIGINT AUTO_INCREMENT PRIMARY KEY,
    source_database VARCHAR(255) NOT NULL,
    source_table VARCHAR(255) NOT NULL,
    target_schema VARCHAR(255) NOT NULL,
    target_table VARCHAR(255) NOT NULL,
    has_primary_key BOOLEAN DEFAULT FALSE,
    primary_key_column VARCHAR(255),
    last_sync_id BIGINT,
    last_sync_time TIMESTAMP,
    last_check_time TIMESTAMP,
    sync_status VARCHAR(50) DEFAULT 'PENDING',
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    CONSTRAINT uk_source UNIQUE (source_database, source_table)
);

-- 数据核对差异日志
CREATE TABLE IF NOT EXISTS sync_check_diff_log (
    id BIGINT AUTO_INCREMENT PRIMARY KEY,
    source_database VARCHAR(255) NOT NULL,
    source_table VARCHAR(255) NOT NULL,
    record_key VARCHAR(500) NOT NULL,
    field_name VARCHAR(255) NOT NULL,
    source_value TEXT,
    target_value TEXT,
    fixed BOOLEAN DEFAULT FALSE,
    check_time TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- 同步任务状态
CREATE TABLE IF NOT EXISTS sync_task_status (
    id BIGINT AUTO_INCREMENT PRIMARY KEY,
    task_id VARCHAR(100) NOT NULL,
    status VARCHAR(50) NOT NULL,
    current_phase VARCHAR(50),
    total_tables INT DEFAULT 0,
    completed_tables INT DEFAULT 0,
    current_table VARCHAR(500),
    incremental_inserted INT DEFAULT 0,
    incremental_updated INT DEFAULT 0,
    check_diffs_found INT DEFAULT 0,
    check_diffs_fixed INT DEFAULT 0,
    start_time TIMESTAMP,
    end_time TIMESTAMP,
    error_message TEXT,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    CONSTRAINT uk_task_id UNIQUE (task_id)
);

-- 创建索引
CREATE TABLE IF NOT EXISTS sync_completion (
    id INT PRIMARY KEY,
    target_key VARCHAR(64) NOT NULL,
    full_sync_complete BOOLEAN NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_check_log_table ON sync_check_diff_log(source_database, source_table);
CREATE INDEX IF NOT EXISTS idx_check_log_time ON sync_check_diff_log(check_time);
CREATE INDEX IF NOT EXISTS idx_task_status ON sync_task_status(task_id, status);
