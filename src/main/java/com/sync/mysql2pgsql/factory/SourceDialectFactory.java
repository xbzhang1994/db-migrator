package com.sync.mysql2pgsql.factory;

import com.sync.mysql2pgsql.dialect.MySQLSourceDialect;
import com.sync.mysql2pgsql.dialect.SourceDatabaseDialect;
import lombok.extern.slf4j.Slf4j;

/**
 * 源数据库方言工厂
 * 根据数据库类型创建对应的 SourceDatabaseDialect 实例
 */
@Slf4j
public class SourceDialectFactory {

    /**
     * 支持的源数据库类型
     */
    public enum SourceDatabaseType {
        MYSQL("mysql", "MySQL"),
        POSTGRESQL("postgresql", "PostgreSQL"),
        ORACLE("oracle", "Oracle");

        private final String code;
        private final String description;

        SourceDatabaseType(String code, String description) {
            this.code = code;
            this.description = description;
        }

        public String getCode() {
            return code;
        }

        public String getDescription() {
            return description;
        }

        public static SourceDatabaseType fromCode(String code) {
            for (SourceDatabaseType type : values()) {
                if (type.code.equalsIgnoreCase(code)) {
                    return type;
                }
            }
            throw new IllegalArgumentException("不支持的源数据库类型: " + code);
        }
    }

    /**
     * 创建源数据库方言实例
     * @param databaseType 数据库类型（mysql、postgresql、oracle）
     * @return 对应的方言实例
     * @throws IllegalArgumentException 如果数据库类型不支持
     */
    public static SourceDatabaseDialect create(String databaseType) {
        return create(databaseType, false);
    }

    public static SourceDatabaseDialect create(String databaseType, boolean ignoreFulltextIndexes) {
        SourceDatabaseType type = SourceDatabaseType.fromCode(databaseType);

        SourceDatabaseDialect dialect = switch (type) {
            case MYSQL -> new MySQLSourceDialect(ignoreFulltextIndexes);
            case POSTGRESQL -> createPostgreSQLDialect();
            case ORACLE -> createOracleDialect();
        };

        log.info("创建源数据库方言: {} ({})", dialect.getName(), type.getDescription());
        return dialect;
    }

    /**
     * 获取支持的源数据库类型列表
     * @return 支持的数据库描述字符串
     */
    public static String getSupportedDatabases() {
        StringBuilder sb = new StringBuilder("支持的源数据库: ");
        for (SourceDatabaseType type : SourceDatabaseType.values()) {
            sb.append(type.getDescription())
              .append(" (")
              .append(type.getCode())
              .append("), ");
        }
        return sb.substring(0, sb.length() - 2);
    }

    // ========== 私有方法：创建具体实例 ==========

    private static SourceDatabaseDialect createPostgreSQLDialect() {
        // TODO: 未来实现
        throw new UnsupportedOperationException("PostgreSQLSourceDialect 尚未实现");
    }

    private static SourceDatabaseDialect createOracleDialect() {
        // TODO: 未来实现
        throw new UnsupportedOperationException("OracleSourceDialect 尚未实现");
    }
}
