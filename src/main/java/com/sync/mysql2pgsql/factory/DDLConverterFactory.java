package com.sync.mysql2pgsql.factory;

import com.sync.mysql2pgsql.config.SyncProperties;
import com.sync.mysql2pgsql.converter.DDLConverter;
import com.sync.mysql2pgsql.converter.MySQL2KingbaseConverter;
import com.sync.mysql2pgsql.converter.MySQL2PostgreSQLKdtsConverter;
import lombok.extern.slf4j.Slf4j;

/**
 * DDL 转换器工厂
 * 根据源和目标数据库类型创建对应的 DDLConverter 实例
 */
@Slf4j
public class DDLConverterFactory {

    /**
     * 创建 DDL 转换器实例
     * @param sourceType 源数据库类型（mysql、postgresql、oracle）
     * @param targetType 目标数据库类型（postgresql、oracle、kingbase）
     * @return 对应的转换器实例
     * @throws IllegalArgumentException 如果不支持该转换组合
     */
    public static DDLConverter create(String sourceType, String targetType) {
        return create(sourceType, targetType, new SyncProperties());
    }

    public static DDLConverter create(String sourceType, String targetType, SyncProperties properties) {
        // 构造转换器 key（如 "mysql2postgresql"）
        String converterKey = buildConverterKey(sourceType, targetType);

        DDLConverter converter = switch (converterKey) {
            case "mysql2postgresql" -> new MySQL2PostgreSQLKdtsConverter(properties);
            case "mysql2oracle" -> createMySQL2OracleConverter();
            case "mysql2kingbase" -> new MySQL2KingbaseConverter(properties);
            case "postgresql2oracle" -> createPostgreSQL2OracleConverter();
            case "postgresql2kingbase" -> createPostgreSQL2KingbaseConverter();
            // 未来可扩展：
            // case "oracle2mysql" -> createOracle2MySQLConverter();
            // case "postgresql2mysql" -> createPostgreSQL2MySQLConverter();
            default -> throw new IllegalArgumentException(
                String.format("不支持的转换组合: %s → %s", sourceType, targetType)
            );
        };

        log.info("创建 DDL 转换器: {}", converter.getName());
        return converter;
    }

    /**
     * 构造转换器 key
     * @param sourceType 源数据库类型
     * @param targetType 目标数据库类型
     * @return 转换器 key（小写，如 "mysql2postgresql"）
     */
    private static String buildConverterKey(String sourceType, String targetType) {
        return sourceType.toLowerCase() + "2" + targetType.toLowerCase();
    }

    /**
     * 获取支持的转换组合列表
     * @return 支持的转换描述字符串
     */
    public static String getSupportedConversions() {
        return "支持的转换组合: " +
               "MySQL → PostgreSQL, " +
               "MySQL → Oracle, " +
               "MySQL → KingBase, " +
               "PostgreSQL → Oracle, " +
               "PostgreSQL → KingBase";
    }

    // ========== 私有方法：创建具体实例 ==========

    private static DDLConverter createMySQL2OracleConverter() {
        // TODO: 未来实现
        throw new UnsupportedOperationException("MySQL2OracleConverter 尚未实现");
    }

    private static DDLConverter createPostgreSQL2OracleConverter() {
        // TODO: 未来实现
        throw new UnsupportedOperationException("PostgreSQL2OracleConverter 尚未实现");
    }

    private static DDLConverter createPostgreSQL2KingbaseConverter() {
        // TODO: 未来实现
        throw new UnsupportedOperationException("PostgreSQL2KingbaseConverter 尚未实现");
    }
}
