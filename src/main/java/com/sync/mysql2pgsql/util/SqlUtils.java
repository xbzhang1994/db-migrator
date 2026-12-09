package com.sync.mysql2pgsql.util;

/**
 * SQL 工具类
 */
public class SqlUtils {

    /**
     * 为标识符添加引号（PostgreSQL 使用双引号，MySQL 使用反引号）
     *
     * @param identifier 标识符（表名、列名等）
     * @param dialect 数据库方言（"postgresql" 或 "mysql"）
     * @return 添加引号后的标识符
     * @throws IllegalArgumentException 如果标识符为空
     */
    public static String quoteIdentifier(String identifier, String dialect) {
        if (identifier == null || identifier.isEmpty()) {
            throw new IllegalArgumentException("标识符不能为空（可能是复合主键表或无主键表）");
        }

        if ("mysql".equalsIgnoreCase(dialect)) {
            // MySQL 使用反引号
            return "`" + identifier.replace("`", "``") + "`";
        } else {
            // PostgreSQL 和其他数据库使用双引号（默认）
            return "\"" + identifier.replace("\"", "\"\"") + "\"";
        }
    }

    /**
     * 为标识符添加引号（默认 PostgreSQL 风格）
     *
     * @param identifier 标识符（表名、列名等）
     * @return 添加引号后的标识符
     * @throws IllegalArgumentException 如果标识符为空
     */
    public static String quoteIdentifier(String identifier) {
        return quoteIdentifier(identifier, "postgresql");
    }

    /**
     * 为 MySQL 标识符添加引号（使用反引号）
     *
     * @param identifier 标识符（表名、列名等）
     * @return 添加反引号后的标识符
     * @throws IllegalArgumentException 如果标识符为空
     */
    public static String quoteMySqlIdentifier(String identifier) {
        return quoteIdentifier(identifier, "mysql");
    }
}
