package com.sync.mysql2pgsql.factory;

import com.sync.mysql2pgsql.dialect.KingbaseTargetDialect;
import com.sync.mysql2pgsql.dialect.PostgreSQLTargetDialect;
import com.sync.mysql2pgsql.dialect.TargetDatabaseDialect;
import lombok.extern.slf4j.Slf4j;

/**
 * 目标数据库方言工厂
 * 根据数据库类型创建对应的 TargetDatabaseDialect 实例
 */
@Slf4j
public class TargetDialectFactory {

    /**
     * 支持的目标数据库类型
     */
    public enum TargetDatabaseType {
        POSTGRESQL("postgresql", "PostgreSQL"),
        ORACLE("oracle", "Oracle"),
        KINGBASE("kingbase", "人大金仓");
        // 未来可扩展：
        // OPENGAUSS("opengauss", "openGauss"),
        // DAMENG("dameng", "达梦"),
        // OSCAR("oscar", "神通");

        private final String code;
        private final String description;

        TargetDatabaseType(String code, String description) {
            this.code = code;
            this.description = description;
        }

        public String getCode() {
            return code;
        }

        public String getDescription() {
            return description;
        }

        public static TargetDatabaseType fromCode(String code) {
            for (TargetDatabaseType type : values()) {
                if (type.code.equalsIgnoreCase(code)) {
                    return type;
                }
            }
            throw new IllegalArgumentException("不支持的目标数据库类型: " + code);
        }
    }

    /**
     * 创建目标数据库方言实例
     * @param databaseType 数据库类型（postgresql、oracle、kingbase）
     * @return 对应的方言实例
     * @throws IllegalArgumentException 如果数据库类型不支持
     */
    public static TargetDatabaseDialect create(String databaseType) {
        TargetDatabaseType type = TargetDatabaseType.fromCode(databaseType);

        TargetDatabaseDialect dialect = switch (type) {
            case POSTGRESQL -> new PostgreSQLTargetDialect();
            case ORACLE -> createOracleDialect();
            case KINGBASE -> createKingbaseDialect();
        };

        log.info("创建目标数据库方言: {} ({})", dialect.getName(), type.getDescription());
        return dialect;
    }

    /**
     * 获取支持的目标数据库类型列表
     * @return 支持的数据库描述字符串
     */
    public static String getSupportedDatabases() {
        StringBuilder sb = new StringBuilder("支持的目标数据库: ");
        for (TargetDatabaseType type : TargetDatabaseType.values()) {
            sb.append(type.getDescription())
              .append(" (")
              .append(type.getCode())
              .append("), ");
        }
        return sb.substring(0, sb.length() - 2);
    }

    // ========== 私有方法：创建具体实例 ==========

    private static TargetDatabaseDialect createOracleDialect() {
        // TODO: 未来实现
        throw new UnsupportedOperationException("OracleTargetDialect 尚未实现");
    }

    private static TargetDatabaseDialect createKingbaseDialect() {
        return new KingbaseTargetDialect();
    }
}
