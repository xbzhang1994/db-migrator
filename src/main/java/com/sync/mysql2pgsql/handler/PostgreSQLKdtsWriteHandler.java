package com.sync.mysql2pgsql.handler;

import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.LocalDateTime;

/** 原生 PostgreSQL 中由 KDTS 创建结构的表的 JDBC 写入处理器。 */
public class PostgreSQLKdtsWriteHandler extends PostgreSQLCompatibleWriteHandler {

    public PostgreSQLKdtsWriteHandler() {
        super(true);
    }

    @Override
    public String getName() {
        return "PostgreSQL KDTS JDBC INSERT / UPSERT";
    }

    @Override
    Object readSourceValue(ResultSet source, String column, String sourceType) throws SQLException {
        if ("TIMESTAMP".equalsIgnoreCase(sourceType)) {
            // 目标列不带时区，保留 MySQL 会话读到的日期和时间。
            return source.getObject(column, LocalDateTime.class);
        }
        if ("YEAR".equalsIgnoreCase(sourceType)) {
            // Connector/J 默认把 YEAR 读成日期，目标列需要原始数字。
            short year = source.getShort(column);
            return source.wasNull() ? null : year;
        }
        return super.readSourceValue(source, column, sourceType);
    }
}
