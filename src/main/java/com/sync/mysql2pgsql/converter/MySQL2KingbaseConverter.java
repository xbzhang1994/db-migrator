package com.sync.mysql2pgsql.converter;

import com.sync.mysql2pgsql.config.SyncProperties;
import com.sync.mysql2pgsql.dialect.KingbaseSequenceSupport;
import com.sync.mysql2pgsql.model.TableMetadata;

import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.List;

public class MySQL2KingbaseConverter implements DDLConverter {

    private final KdtsSchemaMigration migration;
    private final boolean ignoreFulltextIndexes;

    public MySQL2KingbaseConverter(SyncProperties properties) {
        this.migration = new KdtsSchemaMigration(properties, KdtsSchemaMigration.Target.KINGBASE);
        this.ignoreFulltextIndexes = properties.ignoresMySqlFulltextIndexes();
    }

    @Override
    public String getName() {
        return "MySQL → KingbaseES";
    }

    @Override
    public void validateTarget(Connection target) throws SQLException {
        try (Statement statement = target.createStatement();
             ResultSet result = statement.executeQuery("SHOW database_mode")) {
            if (!result.next() || !"mysql".equalsIgnoreCase(result.getString(1))) {
                throw new SQLException("MySQL → KingbaseES 要求目标实例使用 MySQL 兼容模式");
            }
        }
    }

    @Override
    public void provisionTables(Connection source, Connection target, List<TableMetadata> tables) throws SQLException {
        for (TableMetadata table : tables) {
            MySQLSchemaSupport.validateIdentifier(table.getSourceDatabase());
            MySQLSchemaSupport.validateIdentifier(table.getSourceTable());
            if (!table.getSourceDatabase().equals(table.getTargetSchema())) {
                throw new SQLException("金仓目标模式必须与 MySQL 源库同名 " + table.getFullSourceName());
            }
        }

        // 让 KDTS 补齐首次同步失败时尚未创建的结构。
        DatabaseMetaData targetMetadata = target.getMetaData();
        DatabaseMetaData sourceMetadata = source.getMetaData();

        // 检测已有表的列类型错误映射（TINYINT → BIT）
        List<String> warnings = MySQLSchemaSupport.getColumnWarnBadMappings(source, target, tables);
        if (!warnings.isEmpty()) {
            String message = "检测到已有表的列类型错误映射（MySQL TINYINT 被错误映射为 BIT），需要修复后才能继续同步：\n\n"
                    + String.join("\n", warnings) + "\n\n"
                    + "修复方法：\n"
                    + "1. 将错误的 BIT(1) 列改为 SMALLINT\n"
                    + "2. 从 MySQL 源表恢复正确的数值\n"
                    + "3. 重新运行同步";
            throw new SQLException(message);
        }

        List<TableMetadata> missing = MySQLSchemaSupport.findMissingTables(target, tables);
        if (!missing.isEmpty()) {
            String sourceVersion = sourceMetadata.getDatabaseMajorVersion() + "." + sourceMetadata.getDatabaseMinorVersion();
            migration.run(missing, sourceVersion, "V9", MySQLSchemaSupport.needsVendorIndexes(source, missing));
        }
        for (TableMetadata table : tables) {
            MySQLSchemaSupport.verifyTable(sourceMetadata, targetMetadata, table);
        }
        target.setAutoCommit(false);
        try {
            KingbaseTextCapacity.apply(target, tables);
            KingbaseSequenceSupport.prepareUnsignedColumns(source, target, tables);
            KingbaseColumnAttributes.apply(target, tables);
            if (!ignoreFulltextIndexes) {
                MySQLFulltextIndexes.apply(source, target, tables);
            }
            MySQLSchemaSupport.prepareIndexes(source, target, tables);
            MySQLTableComments.apply(source, target, tables, ignoreFulltextIndexes);
            target.commit();
        } catch (SQLException | RuntimeException e) {
            try {
                target.rollback();
            } catch (SQLException rollbackFailure) {
                e.addSuppressed(rollbackFailure);
            }
            throw e;
        }
        target.setAutoCommit(true);
    }
}
