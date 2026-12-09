package com.sync.mysql2pgsql.converter;

import com.sync.mysql2pgsql.model.TableMetadata;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.List;

/**
 * DDL 转换器接口
 * 职责：将源数据库的 DDL 转换为目标数据库的 DDL
 *
 * 每个实现负责一种源库到目标库的结构迁移。
 */
public interface DDLConverter {

    /**
     * 获取转换器名称
     * @return 转换器名称，例如 "MySQL → PostgreSQL"
     */
    String getName();

    default String targetSchemaName(String sourceDatabase) {
        return sourceDatabase;
    }

    default void validateTarget(Connection target) throws SQLException {
    }

    default void validateExistingTables(Connection target, List<TableMetadata> tables) throws SQLException {
    }

    /** 迁移所选表的结构。实现可批量建表，也可按表处理。 */
    void provisionTables(Connection source, Connection target, List<TableMetadata> tables) throws SQLException;
}
