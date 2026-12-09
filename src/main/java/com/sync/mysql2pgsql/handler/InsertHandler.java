package com.sync.mysql2pgsql.handler;

import com.sync.mysql2pgsql.model.TableMetadata;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;

/**
 * INSERT 处理器接口
 * 职责：生成和执行简单 INSERT 语句（全量同步，TRUNCATE 后）
 *
 * 当前实现通过 PostgreSQLKdtsWriteHandler 和 KingbaseWriteHandler 写入目标库。
 */
public interface InsertHandler {

    /**
     * 获取处理器名称
     * @return 处理器名称，如 "Generic INSERT"、"PostgreSQL COPY"
     */
    String getName();

    /**
     * 构建 INSERT SQL 语句模板
     * @param targetTable 目标表元数据
     * @return SQL 语句（带 ? 占位符）
     *
     * 示例：INSERT INTO target (col1, col2) VALUES (?, ?)
     */
    String buildInsertSql(TableMetadata targetTable);

    /**
     * 执行单条 INSERT
     * @param targetConn 目标数据库连接
     * @param targetTable 目标表元数据
     * @param sourceData 源数据（当前行的 ResultSet，已定位到具体行）
     * @return 影响的行数
     * @throws SQLException 执行失败
     */
    int executeInsert(Connection targetConn,
                      TableMetadata targetTable,
                      ResultSet sourceData) throws SQLException;

    /**
     * 执行批量 INSERT（性能优化）
     * @param targetConn 目标数据库连接
     * @param targetTable 目标表元数据
     * @param sourceData 源数据（整个 ResultSet，从第一行开始）
     * @param batchSize 批次大小
     * @return 影响的总行数
     * @throws SQLException 执行失败
     */
    int executeBatchInsert(Connection targetConn,
                           TableMetadata targetTable,
                           ResultSet sourceData,
                           int batchSize) throws SQLException;

    /**
     * 是否支持批量 INSERT
     * @return true 如果支持批量操作
     */
    boolean supportsBatchInsert();
}
