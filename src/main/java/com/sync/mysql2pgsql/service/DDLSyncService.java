package com.sync.mysql2pgsql.service;

import com.sync.mysql2pgsql.config.SyncProperties;
import com.sync.mysql2pgsql.converter.DDLConverter;
import com.sync.mysql2pgsql.dialect.SourceDatabaseDialect;
import com.sync.mysql2pgsql.dialect.TargetDatabaseDialect;
import com.sync.mysql2pgsql.model.TableMetadata;
import com.sync.mysql2pgsql.repository.MetadataRepository;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.stereotype.Service;

import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;
import java.util.regex.Pattern;

@Slf4j
@Service
public class DDLSyncService {

    private final DataSource sourceDataSource;
    private final DataSource targetDataSource;
    private final SyncProperties syncProperties;
    private final MetadataRepository metadataRepository;

    private final SourceDatabaseDialect sourceDialect;
    private final DDLConverter ddlConverter;
    private final TargetDatabaseDialect targetDialect;

    public DDLSyncService(@Qualifier("sourceDataSource") DataSource sourceDataSource,
                          @Qualifier("targetDataSource") DataSource targetDataSource,
                          SyncProperties syncProperties,
                          MetadataRepository metadataRepository,
                          SourceDatabaseDialect sourceDialect,
                          DDLConverter ddlConverter,
                          TargetDatabaseDialect targetDialect) {
        this.sourceDataSource = sourceDataSource;
        this.targetDataSource = targetDataSource;
        this.syncProperties = syncProperties;
        this.metadataRepository = metadataRepository;
        this.sourceDialect = sourceDialect;
        this.ddlConverter = ddlConverter;
        this.targetDialect = targetDialect;

        log.info("DDLSyncService 初始化: {} → {}",
                sourceDialect.getName(), targetDialect.getName());
        log.info("DDL 转换器: {}", ddlConverter.getName());
    }

    /**
     * 执行 DDL 同步
     */
    public List<TableMetadata> syncDDL() throws SQLException {
        log.info("开始 DDL 同步...");
        log.info("源数据库: {}", sourceDialect.getName());
        log.info("目标数据库: {}", targetDialect.getName());
        log.info("转换器: {}", ddlConverter.getName());

        List<TableMetadata> tables = new ArrayList<>();
        logIgnoreRules();
        try (Connection source = sourceDataSource.getConnection();
             Connection target = targetDataSource.getConnection()) {
            ddlConverter.validateTarget(target);
            List<String> targetSchemas = new ArrayList<>();
            for (String database : sourceDialect.getAllDatabases(source)) {
                if (shouldIgnoreDatabase(database)) {
                    continue;
                }
                String schema = ddlConverter.targetSchemaName(database);
                targetSchemas.add(schema);
                for (String tableName : sourceDialect.getAllTables(source, database)) {
                    if (!shouldIgnoreTable(database, tableName)) {
                        TableMetadata table = sourceDialect.getTableMetadata(source, database, tableName);
                        table.setTargetSchema(schema);
                        tables.add(table);
                    }
                }
            }
            ddlConverter.provisionTables(source, target, tables);
            try (Statement statement = target.createStatement()) {
                for (String schema : targetSchemas) {
                    statement.execute(targetDialect.buildCreateSchemaSql(schema));
                }
            }
        }
        tables.forEach(metadataRepository::saveTableMetadata);
        log.info("批量 DDL 同步完成，共 {} 个表", tables.size());
        return tables;
    }

    /** 读取增量同步和数据核对需要处理的表。 */
    public List<TableMetadata> loadSynchronizedTables() throws SQLException {
        List<TableMetadata> tables = filterDataTables(filterIgnoredTables(metadataRepository.getAllTableMetadata()));
        if (tables.isEmpty()) {
            return tables;
        }
        try (Connection source = sourceDataSource.getConnection()) {
            List<TableMetadata> refreshed = new ArrayList<>(tables.size());
            for (TableMetadata saved : tables) {
                try {
                    TableMetadata table = sourceDialect.getTableMetadata(source, saved.getSourceDatabase(), saved.getSourceTable());
                    if (table.getColumns().isEmpty()) {
                        throw new SQLException("已登记的源表不存在或无法读取 " + saved.getFullSourceName());
                    }
                    table.setTargetSchema(saved.getTargetSchema());
                    table.setTargetTable(saved.getTargetTable());
                    table.setLastSyncId(saved.getLastSyncId());
                    refreshed.add(table);
                } catch (SQLException e) {
                    if (targetDialect.requiresCompleteSync()) {
                        throw e;
                    }
                    log.warn("读取已登记表的元数据失败 {}: {}", saved.getFullSourceName(), e.getMessage());
                }
            }
            if (syncProperties.usesPostgreSqlKdts() && !refreshed.isEmpty()) {
                try (Connection target = targetDataSource.getConnection()) {
                    ddlConverter.validateExistingTables(target, refreshed);
                }
            }
            return refreshed;
        }
    }

    /**
     * 打印忽略规则，便于确认配置是否生效
     * 表规则必须写成 "库名.表名"（可用通配符），不含 "." 的规则匹配不到任何表
     */
    private void logIgnoreRules() {
        SyncProperties.Ignore ignore = syncProperties.getIgnore();
        log.info("忽略规则: 数据库 {}，表 {}，表数据 {}（% 或 * 匹配任意个字符，其他字符按原样匹配，不区分大小写）",
                ignore.getDatabases(), ignore.getTables(), ignore.getTableData());
        for (String pattern : ignore.getTables()) {
            if (pattern == null || !pattern.contains(".")) {
                log.warn("忽略规则 [{}] 不是 \"库名.表名\" 格式，不会匹配任何表", pattern);
            }
        }
    }

    /**
     * 从表清单中去掉命中忽略规则的表
     * 增量运行和自动增量循环的表清单来自 H2 元数据，首次运行之后新加的忽略规则也要在这里生效
     * 只是不再同步、不再核对，不删除目标库里已有的表和数据
     */
    public List<TableMetadata> filterIgnoredTables(List<TableMetadata> tables) {
        List<TableMetadata> kept = new ArrayList<>(tables.size());
        List<String> ignored = new ArrayList<>();
        for (TableMetadata table : tables) {
            String db = table.getSourceDatabase();
            if (shouldIgnoreDatabase(db) || shouldIgnoreTable(db, table.getSourceTable())) {
                ignored.add(db + "." + table.getSourceTable());
            } else {
                kept.add(table);
            }
        }
        if (!ignored.isEmpty()) {
            log.info("按忽略规则跳过 {} 个表（不同步、不核对，目标库已有的表和数据保留）: {}", ignored.size(), ignored);
        }
        return kept;
    }

    /** 按源表全名筛选需要同步数据的表。DDL 同步使用原始清单。 */
    public List<TableMetadata> filterDataTables(List<TableMetadata> tables) {
        List<String> patterns = syncProperties.getIgnore().getTableData();
        if (patterns.isEmpty()) {
            return tables;
        }

        List<TableMetadata> kept = new ArrayList<>(tables.size());
        List<String> ignored = new ArrayList<>();
        for (TableMetadata table : tables) {
            String name = table.getFullSourceName();
            if (patterns.stream().anyMatch(pattern -> matchPattern(name, pattern))) {
                ignored.add(name);
            } else {
                kept.add(table);
            }
        }
        if (!ignored.isEmpty()) {
            log.info("按表数据忽略规则只同步结构，共 {} 张表 {}", ignored.size(), ignored);
        }
        return kept;
    }

    /**
     * 检查是否应该忽略数据库
     */
    private boolean shouldIgnoreDatabase(String dbName) {
        return syncProperties.getIgnore().getDatabases().stream()
                .anyMatch(pattern -> matchPattern(dbName, pattern));
    }

    /**
     * 检查是否应该忽略表（规则按 "库名.表名" 匹配）
     */
    private boolean shouldIgnoreTable(String dbName, String tableName) {
        String fullName = dbName + "." + tableName;
        return syncProperties.getIgnore().getTables().stream()
                .anyMatch(pattern -> matchPattern(fullName, pattern));
    }

    /**
     * 通配符匹配：% 或 * 匹配任意个字符，其他字符（包括 _ 和 .）按原样匹配，不区分大小写
     * 原实现把 _ 当成单字符通配符、"." 也没有转义，"%.temp_%" 会误匹配 operation_ticket_template 这类表名
     */
    private boolean matchPattern(String text, String pattern) {
        if (text == null || pattern == null || pattern.isBlank()) {
            return false;
        }
        StringBuilder regex = new StringBuilder();
        StringBuilder literal = new StringBuilder();
        for (char ch : pattern.trim().toCharArray()) {
            if (ch == '%' || ch == '*') {
                if (!literal.isEmpty()) {
                    regex.append(Pattern.quote(literal.toString()));
                    literal.setLength(0);
                }
                regex.append(".*");
            } else {
                literal.append(ch);
            }
        }
        if (!literal.isEmpty()) {
            regex.append(Pattern.quote(literal.toString()));
        }
        return Pattern.compile(regex.toString(), Pattern.CASE_INSENSITIVE | Pattern.UNICODE_CASE | Pattern.DOTALL)
                .matcher(text).matches();
    }

}
