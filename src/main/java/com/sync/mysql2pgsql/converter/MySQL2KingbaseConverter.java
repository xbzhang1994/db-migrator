package com.sync.mysql2pgsql.converter;

import com.sync.mysql2pgsql.config.SyncProperties;
import com.sync.mysql2pgsql.dialect.KingbaseSequenceSupport;
import com.sync.mysql2pgsql.dialect.KingbaseTargetDatabase;
import com.sync.mysql2pgsql.model.TableMetadata;

import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.SQLException;
import java.util.List;
import java.util.Set;

public class MySQL2KingbaseConverter implements DDLConverter {

    private final KdtsSchemaMigration migration;
    private final boolean ignoreFulltextIndexes;
    private final boolean requireUtf8GeneralCi;

    public MySQL2KingbaseConverter(SyncProperties properties) {
        this.migration = new KdtsSchemaMigration(properties, KdtsSchemaMigration.Target.KINGBASE);
        this.ignoreFulltextIndexes = properties.ignoresMySqlFulltextIndexes();
        this.requireUtf8GeneralCi = properties.getKingbase().isRequireUtf8GeneralCi();
    }

    @Override
    public String getName() {
        return "MySQL → KingbaseES";
    }

    @Override
    public void validateTarget(Connection target) throws SQLException {
        if (requireUtf8GeneralCi) {
            KingbaseTargetDatabase.verify(target);
        } else {
            KingbaseTargetDatabase.verifyMode(target);
        }
    }

    @Override
    public void validateExistingTables(Connection target, List<TableMetadata> tables) throws SQLException {
        validateTarget(target);
        if (requireUtf8GeneralCi) {
            KingbaseColumnCollations.verifyBinaryColumns(target, tables);
        }
        DatabaseMetaData metadata = target.getMetaData();
        for (TableMetadata table : tables) {
            MySQLSchemaSupport.verifyTinyIntColumns(metadata, table);
        }
        KingbaseFloatColumns.verify(target, tables);
        KingbaseColumnCollations.warnDifferences(target, tables);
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
        List<TableMetadata> missing = MySQLSchemaSupport.findMissingTables(target, tables);
        if (!missing.isEmpty()) {
            String sourceVersion = sourceMetadata.getDatabaseMajorVersion() + "." + sourceMetadata.getDatabaseMinorVersion();
            migration.provisionMissingTables(source, target, missing, sourceVersion, "V9");
        }
        Set<TableMetadata> newTables = Set.copyOf(missing);
        for (TableMetadata table : tables) {
            if (!newTables.contains(table)) {
                MySQLSchemaSupport.verifyTable(sourceMetadata, targetMetadata, table, false);
            }
        }
        target.setAutoCommit(false);
        try {
            for (TableMetadata table : missing) {
                MySQLSchemaSupport.verifyTable(sourceMetadata, targetMetadata, table, true);
            }
            KingbaseFloatColumns.apply(target, tables);
            KingbaseTextCapacity.apply(target, tables);
            KingbaseSequenceSupport.prepareUnsignedColumns(source, target, tables);
            KingbaseColumnAttributes.apply(target, tables);
            if (requireUtf8GeneralCi) {
                KingbaseColumnCollations.applyBinaryColumns(target, tables);
            }
            if (!ignoreFulltextIndexes) {
                MySQLFulltextIndexes.apply(source, target, tables);
            }
            MySQLSchemaSupport.prepareIndexes(source, target, tables);
            MySQLTableComments.apply(source, target, tables, ignoreFulltextIndexes);
            KingbaseColumnCollations.warnDifferences(target, tables);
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
