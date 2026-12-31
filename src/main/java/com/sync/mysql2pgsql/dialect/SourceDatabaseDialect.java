package com.sync.mysql2pgsql.dialect;

import com.sync.mysql2pgsql.model.TableMetadata;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * 源数据库方言接口
 * 职责：从源数据库提取元数据和数据
 *
 * 实现类：
 * - MySQLSourceDialect: 读取 MySQL 的 INFORMATION_SCHEMA
 * - PostgreSQLSourceDialect: 读取 PostgreSQL 的 pg_catalog
 * - OracleSourceDialect: 读取 Oracle 的 ALL_TAB_COLUMNS
 */
public interface SourceDatabaseDialect {

    /**
     * 获取方言名称
     * @return 方言名称，如 "MySQL"、"PostgreSQL"
     */
    String getName();

    // ========== 元数据提取 ==========

    /**
     * 获取所有数据库/Schema 列表
     * @param conn 数据库连接
     * @return 数据库名称列表
     * @throws SQLException 查询失败
     */
    List<String> getAllDatabases(Connection conn) throws SQLException;

    /**
     * 获取指定数据库中的所有表
     * @param conn 数据库连接
     * @param database 数据库名称
     * @return 表名列表
     * @throws SQLException 查询失败
     */
    List<String> getAllTables(Connection conn, String database) throws SQLException;

    /**
     * 获取表的完整元数据（列、主键、索引、约束）
     * @param conn 数据库连接
     * @param database 数据库名称
     * @param table 表名
     * @return 表元数据对象
     * @throws SQLException 查询失败
     */
    TableMetadata getTableMetadata(Connection conn, String database, String table) throws SQLException;

    // ========== 数据查询 ==========

    /**
     * 查询表的全量数据（分页）
     * @param conn 数据库连接
     * @param table 表元数据
     * @param offset 起始偏移量
     * @param limit 查询行数
     * @return 结果集（需要调用方关闭）
     * @throws SQLException 查询失败
     */
    ResultSet queryTableData(Connection conn, TableMetadata table, long offset, int limit) throws SQLException;

    /**
     * 查询增量数据（基于主键）
     * @param conn 数据库连接
     * @param table 表元数据
     * @param lastValue 上次同步的最后一个主键值
     * @param limit 查询行数
     * @return 结果集（需要调用方关闭）
     * @throws SQLException 查询失败
     */
    ResultSet queryIncrementalDataByPrimaryKey(Connection conn, TableMetadata table,
                                                Object lastValue, int limit) throws SQLException;

    /**
     * 查询表数据（用于数据核对，按主键排序）
     * @param conn 数据库连接
     * @param table 表元数据
     * @return 结果集（需要调用方关闭）
     * @throws SQLException 查询失败
     */
    ResultSet queryTableDataForCheck(Connection conn, TableMetadata table) throws SQLException;

    // ========== 统计信息 ==========

    /**
     * 获取表的行数
     * @param conn 数据库连接
     * @param table 表元数据
     * @return 行数
     * @throws SQLException 查询失败
     */
    long getTableRowCount(Connection conn, TableMetadata table) throws SQLException;

    /**
     * 获取表的平均行大小（字节）
     * @param conn 数据库连接
     * @param table 表元数据
     * @return 平均行大小（字节）
     * @throws SQLException 查询失败
     */
    long getAverageRowSize(Connection conn, TableMetadata table) throws SQLException;

    // ========== 工具方法 ==========

    /**
     * SQL 标识符引用
     * MySQL: `identifier`
     * PostgreSQL: "identifier"
     * Oracle: "IDENTIFIER"
     *
     * @param identifier 标识符（表名、列名等）
     * @return 引用后的标识符
     */
    String quoteIdentifier(String identifier);

    // ========== 外键依赖分析（Phase 1 新增）==========

    /**
     * 获取表之间的外键依赖关系
     * 用于确定表的写入顺序（父表先写，子表后写）
     *
     * @param conn 数据库连接
     * @param tables 要分析的表列表
     * @return 外键依赖关系，Map<子表完整名称, Set<父表完整名称>>
     * @throws SQLException 查询失败
     */
    Map<String, Set<String>> getForeignKeyDependencies(Connection conn, List<TableMetadata> tables) throws SQLException;

    // ========== 高级数据查询（Phase 1 新增）==========

    /**
     * 构建 Keyset 分页查询的 SQL
     * 用于有主键表的高效分页（避免 OFFSET 性能问题）
     *
     * Keyset 分页原理：WHERE 主键 > 上一批最后一行的主键 ORDER BY 主键 LIMIT n
     * 对于复合主键 (a, b)，条件展开为：a > ? OR (a = ? AND b > ?)
     *
     * @param table 表元数据
     * @param isFirstBatch true=首批查询（无 WHERE 条件），false=后续批次（带 WHERE 条件）
     * @return SQL 查询语句
     */
    String buildKeysetQuerySql(TableMetadata table, boolean isFirstBatch);

    /**
     * 为 Keyset 查询绑定主键参数
     * 参数顺序与 buildKeysetQuerySql 中的占位符顺序一致
     *
     * 示例：复合主键 (a, b, c)，占位符顺序为：
     * a > ? OR (a = ? AND b > ?) OR (a = ? AND b = ? AND c > ?)
     * 参数绑定顺序：lastKey[0], lastKey[0], lastKey[1], lastKey[0], lastKey[1], lastKey[2]
     *
     * @param stmt 准备好的语句
     * @param lastKey 上一批最后一行的主键值数组（按主键列顺序）
     * @throws SQLException 参数绑定失败
     */
    void bindKeysetParameters(PreparedStatement stmt, Object[] lastKey) throws SQLException;

    /**
     * 构建无主键表的全表查询 SQL
     * 注意：无主键表无法保证顺序，不应使用 LIMIT/OFFSET 分页
     *
     * @param table 表元数据
     * @return SQL 查询语句
     */
    String buildStreamingQuerySql(TableMetadata table);

    /**
     * 配置流式读取的 Statement
     * 设置合适的 fetchSize 和 resultSetType，避免一次性加载整表到内存
     *
     * MySQL: TYPE_FORWARD_ONLY + CONCUR_READ_ONLY + fetchSize = Integer.MIN_VALUE
     * PostgreSQL: TYPE_FORWARD_ONLY + fetchSize = 合适的批次大小
     *
     * @param stmt 要配置的 Statement
     * @throws SQLException 配置失败
     */
    void configureStreamingStatement(Statement stmt) throws SQLException;

    /**
     * 构建数据核对的查询 SQL
     * 按主键排序，用于逐行对比源表和目标表
     *
     * @param table 表元数据
     * @return SQL 查询语句
     */
    String buildCheckQuerySql(TableMetadata table);

    /**
     * 单列整型主键核对能否在可重复读事务内使用 buildKeysetQuerySql 分页。
     * 默认仍使用流式核对。
     */
    default boolean supportsKeysetCheck() {
        return false;
    }

    /**
     * 配置数据核对的 Statement
     * 设置流式读取，避免内存溢出
     *
     * @param stmt 要配置的 Statement
     * @throws SQLException 配置失败
     */
    void configureCheckStatement(Statement stmt) throws SQLException;
}
