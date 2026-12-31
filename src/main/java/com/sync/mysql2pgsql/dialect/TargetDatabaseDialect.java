package com.sync.mysql2pgsql.dialect;

import com.sync.mysql2pgsql.config.SyncProperties;
import com.sync.mysql2pgsql.handler.InsertHandler;
import com.sync.mysql2pgsql.handler.UpsertHandler;
import com.sync.mysql2pgsql.model.IndexMetadata;
import com.sync.mysql2pgsql.model.TableMetadata;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.List;
import java.util.function.BooleanSupplier;
import java.util.stream.Collectors;

/**
 * 目标数据库方言接口
 * 职责：在目标数据库执行 DDL 和 DML
 *
 * 实现类：
 * - PostgreSQLTargetDialect: PostgreSQL 目标数据库
 * - OracleTargetDialect: Oracle 目标数据库
 * - KingbaseTargetDialect: 人大金仓目标数据库
 */
public interface TargetDatabaseDialect {

    /**
     * 获取方言名称
     * @return 方言名称，如 "PostgreSQL"、"Oracle"
     */
    String getName();

    /** 在连接池首次连接前准备目标数据库。仅在需要创建新库时查询已有同步进度。 */
    default void prepareTargetDatabase(SyncProperties properties, BooleanSupplier hasSyncState) throws SQLException {
    }

    // ========== DDL 生成 ==========

    /**
     * 构建创建 Schema 的 SQL
     * @param schemaName Schema 名称
     * @return CREATE SCHEMA SQL 语句
     */
    String buildCreateSchemaSql(String schemaName);

    /**
     * 构建创建表的 SQL
     * @param table 表元数据
     * @return CREATE TABLE SQL 语句
     */
    String buildCreateTableSql(TableMetadata table);

    /**
     * 构建创建索引的 SQL
     * @param index 索引元数据
     * @param table 表元数据
     * @return CREATE INDEX SQL 语句
     */
    String buildCreateIndexSql(IndexMetadata index, TableMetadata table);

    /**
     * 构建添加列注释的 SQL
     * @param schema Schema 名称
     * @param table 表名
     * @param column 列名
     * @param comment 注释内容
     * @return COMMENT ON COLUMN SQL 语句
     */
    String buildAddColumnCommentSql(String schema, String table, String column, String comment);

    /**
     * 构建添加表注释的 SQL
     * @param schema Schema 名称
     * @param table 表名
     * @param comment 注释内容
     * @return COMMENT ON TABLE SQL 语句
     */
    String buildAddTableCommentSql(String schema, String table, String comment);

    /**
     * 构建创建触发器的 SQL
     * @param triggerName 触发器名称
     * @param table 表元数据
     * @param triggerBody 触发器体
     * @return CREATE TRIGGER SQL 语句
     */
    String buildCreateTriggerSql(String triggerName, TableMetadata table, String triggerBody);

    // ========== DML 生成（简单语句）==========

    /**
     * 构建 UPDATE 语句（用于数据核对修复）
     * @param table 表元数据
     * @return UPDATE SQL 语句模板（带 WHERE pk = ?）
     */
    String buildUpdateSql(TableMetadata table);

    /**
     * 构建 DELETE 语句（用于删除目标多余的行）
     * @param table 表元数据
     * @return DELETE SQL 语句模板（带 WHERE pk = ?）
     */
    String buildDeleteSql(TableMetadata table);

    /**
     * 构建 TRUNCATE 语句
     * @param schema Schema 名称
     * @param table 表名
     * @return TRUNCATE TABLE SQL 语句
     */
    String buildTruncateSql(String schema, String table);

    /**
     * 构建数据核对的查询语句（按主键排序，用于逐行对比）
     * @param table 表元数据
     * @param orderByColumn 排序列（通常是主键）
     * @return SELECT SQL 语句
     */
    String buildSelectAllSql(TableMetadata table, String orderByColumn);

    // ========== 数据写入处理器（组合模式）==========

    /**
     * 获取 INSERT 处理器
     * 用于全量同步（TRUNCATE 后批量插入）
     * @return INSERT 处理器实例
     */
    InsertHandler getInsertHandler();

    /**
     * 获取 UPSERT 处理器
     * 用于增量同步、数据核对修复
     * @return UPSERT 处理器实例
     */
    UpsertHandler getUpsertHandler();

    /** 数据核对时采用与目标写入一致的文本值。 */
    default String normalizeSourceText(String value) {
        return value;
    }

    default void bindPrimaryKey(PreparedStatement statement, TableMetadata table, ResultSet sourceRow)
            throws SQLException {
        List<String> columns = table.getPrimaryKeyColumns();
        for (int index = 0; index < columns.size(); index++) {
            statement.setObject(index + 1, sourceRow.getObject(columns.get(index)));
        }
    }

    default String buildPrimaryKeyPredicate(Connection connection, TableMetadata table) throws SQLException {
        return table.getPrimaryKeyColumns().stream()
                .map(column -> quoteIdentifier(column) + " = ?")
                .collect(Collectors.joining(" AND "));
    }

    default boolean requiresCompleteSync() {
        return false;
    }

    default boolean adjustOwnedSequences(Connection connection, List<TableMetadata> tables) throws SQLException {
        return false;
    }

    /**
     * 获取连接初始化 SQL
     * 在创建新连接时执行，用于设置会话级参数
     *
     * @return 初始化 SQL 语句，返回 null 表示不需要初始化
     */
    default String getConnectionInitSql() {
        return null;
    }

    // ========== 工具方法 ==========

    /**
     * SQL 标识符引用
     * PostgreSQL: "identifier"
     * MySQL: `identifier`
     * Oracle: "IDENTIFIER"
     *
     * @param identifier 标识符（表名、列名等）
     * @return 引用后的标识符
     */
    String quoteIdentifier(String identifier);

    /**
     * 是否支持 ON CONFLICT 子句
     * @return true 如果支持（如 PostgreSQL）
     */
    boolean supportsOnConflict();

    /**
     * 是否支持 TRUNCATE ... CASCADE
     * @return true 如果支持
     */
    boolean supportsTruncateCascade();
}
