package com.sync.mysql2pgsql.converter;

import com.sync.mysql2pgsql.config.SyncProperties;
import com.sync.mysql2pgsql.model.TableMetadata;
import lombok.extern.slf4j.Slf4j;

import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.SQLException;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

@Slf4j
public final class MySQL2PostgreSQLKdtsConverter implements DDLConverter {

    private final KdtsSchemaMigration migration;
    private final boolean ignoreFulltextIndexes;

    public MySQL2PostgreSQLKdtsConverter(SyncProperties properties) {
        migration = new KdtsSchemaMigration(properties, KdtsSchemaMigration.Target.POSTGRESQL);
        ignoreFulltextIndexes = properties.ignoresMySqlFulltextIndexes();
    }

    @Override
    public String getName() {
        return "MySQL → PostgreSQL (KDTS)";
    }

    @Override
    public void validateTarget(Connection target) throws SQLException {
        if (target.getMetaData().getDatabaseMajorVersion() < 12) {
            throw new SQLException("MySQL → PostgreSQL 的 KDTS 同步要求 PostgreSQL 12 或以上版本");
        }
    }

    @Override
    public void provisionTables(Connection source, Connection target, List<TableMetadata> tables) throws SQLException {
        for (TableMetadata table : tables) {
            MySQLSchemaSupport.validateIdentifier(table.getSourceDatabase());
            MySQLSchemaSupport.validateIdentifier(table.getSourceTable());
            if (!table.getSourceDatabase().equals(table.getTargetSchema())) {
                throw new SQLException("PostgreSQL 目标模式必须与 MySQL 源库同名 " + table.getFullSourceName());
            }
        }

        DatabaseMetaData sourceMetadata = source.getMetaData();
        DatabaseMetaData targetMetadata = target.getMetaData();
        List<TableMetadata> missing = MySQLSchemaSupport.findMissingTables(target, tables);
        Set<TableMetadata> missingSet = Set.copyOf(missing);
        validateExistingTables(target, tables.stream().filter(table -> !missingSet.contains(table)).toList());
        if (!missing.isEmpty()) {
            String sourceVersion = sourceMetadata.getDatabaseMajorVersion() + "." + sourceMetadata.getDatabaseMinorVersion();
            String targetVersion = Integer.toString(targetMetadata.getDatabaseMajorVersion());
            provisionMissingTables(source, target, missing, sourceVersion, targetVersion);
            validateExistingTables(target, missing);
        }

        target.setAutoCommit(false);
        try {
            PostgreSQLColumnAttributes.apply(target, tables);
            if (!ignoreFulltextIndexes) {
                MySQLFulltextIndexes.apply(source, target, tables);
            }
            MySQLSchemaSupport.prepareIndexes(source, target, tables);
            PostgreSQLForeignKeys.apply(source, target, tables);
            MySQLTableComments.apply(source, target, tables, ignoreFulltextIndexes);
            for (TableMetadata table : tables) {
                MySQLSchemaSupport.verifyColumnsAndPrimaryKey(targetMetadata, table);
            }
            target.commit();
        } catch (SQLException | RuntimeException error) {
            try {
                target.rollback();
            } catch (SQLException rollbackError) {
                error.addSuppressed(rollbackError);
            }
            throw error;
        }
        target.setAutoCommit(true);
    }

    @Override
    public void validateExistingTables(Connection target, List<TableMetadata> tables) throws SQLException {
        PostgreSQLColumnTypes.verify(target, tables);
    }

    private void provisionMissingTables(Connection source, Connection target, List<TableMetadata> missing,
                                        String sourceVersion, String targetVersion) throws SQLException {
        try {
            migration.run(missing, sourceVersion, targetVersion, MySQLSchemaSupport.needsVendorIndexes(source, missing));
        } catch (KdtsSchemaMigration.ConcurrentSchemaJobException firstFailure) {
            List<TableMetadata> remaining = MySQLSchemaSupport.findMissingTables(target, missing);
            if (remaining.isEmpty() || remaining.size() == missing.size()) {
                throw firstFailure;
            }
            // KDTS 并行迁移多个源库时可能留下部分已建表，按源库重试余下的表。
            log.warn("KDTS 建表部分完成，按源库重试剩余 {} 张表。{}", remaining.size(), firstFailure.getMessage());
            Map<String, List<TableMetadata>> byDatabase = remaining.stream()
                    .collect(Collectors.groupingBy(TableMetadata::getSourceDatabase));
            try {
                for (List<TableMetadata> database : byDatabase.values()) {
                    migration.run(database, sourceVersion, targetVersion,
                            MySQLSchemaSupport.needsVendorIndexes(source, database));
                }
            } catch (SQLException retryFailure) {
                retryFailure.addSuppressed(firstFailure);
                throw retryFailure;
            }
        }
    }
}
