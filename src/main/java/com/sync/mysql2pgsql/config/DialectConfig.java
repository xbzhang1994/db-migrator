package com.sync.mysql2pgsql.config;

import com.sync.mysql2pgsql.converter.DDLConverter;
import com.sync.mysql2pgsql.dialect.SourceDatabaseDialect;
import com.sync.mysql2pgsql.dialect.TargetDatabaseDialect;
import com.sync.mysql2pgsql.factory.DDLConverterFactory;
import com.sync.mysql2pgsql.factory.SourceDialectFactory;
import com.sync.mysql2pgsql.factory.TargetDialectFactory;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/**
 * 数据库方言配置
 * 根据配置创建源方言、目标方言和 DDL 转换器
 */
@Slf4j
@Configuration
@RequiredArgsConstructor
public class DialectConfig {

    private final SyncProperties syncProperties;

    /**
     * 创建源数据库方言 Bean
     */
    @Bean
    public SourceDatabaseDialect sourceDialect() {
        String sourceType = syncProperties.getSource().getType();

        if (sourceType == null || sourceType.isEmpty()) {
            throw new IllegalStateException("源数据库类型未配置，请在 application.yml 中设置 sync.source.type");
        }

        log.info("配置的源数据库类型: {}", sourceType);
        log.info(SourceDialectFactory.getSupportedDatabases());

        SourceDatabaseDialect dialect = SourceDialectFactory.create(sourceType, syncProperties.ignoresMySqlFulltextIndexes());

        log.info("源数据库方言初始化完成: {}", dialect.getName());

        return dialect;
    }

    /**
     * 创建目标数据库方言 Bean
     */
    @Bean
    public TargetDatabaseDialect targetDialect() {
        String targetType = syncProperties.getTarget().getType();

        if (targetType == null || targetType.isEmpty()) {
            throw new IllegalStateException("目标数据库类型未配置，请在 application.yml 中设置 sync.target.type");
        }

        log.info("配置的目标数据库类型: {}", targetType);
        log.info(TargetDialectFactory.getSupportedDatabases());

        TargetDatabaseDialect dialect = TargetDialectFactory.create(targetType);

        log.info("目标数据库方言初始化完成: {}", dialect.getName());

        return dialect;
    }

    /**
     * 创建 DDL 转换器 Bean
     */
    @Bean
    public DDLConverter ddlConverter() {
        String sourceType = syncProperties.getSource().getType();
        String targetType = syncProperties.getTarget().getType();

        if (sourceType == null || sourceType.isEmpty() || targetType == null || targetType.isEmpty()) {
            throw new IllegalStateException("数据库类型未配置完整");
        }

        log.info("配置的转换组合: {} → {}", sourceType, targetType);
        log.info(DDLConverterFactory.getSupportedConversions());

        DDLConverter converter = DDLConverterFactory.create(sourceType, targetType, syncProperties);

        log.info("DDL 转换器初始化完成: {}", converter.getName());

        return converter;
    }
}
