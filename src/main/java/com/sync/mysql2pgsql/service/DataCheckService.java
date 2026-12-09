package com.sync.mysql2pgsql.service;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.sync.mysql2pgsql.config.SyncProperties;
import com.sync.mysql2pgsql.dialect.SourceDatabaseDialect;
import com.sync.mysql2pgsql.dialect.TargetDatabaseDialect;
import com.sync.mysql2pgsql.handler.UpsertHandler;
import com.sync.mysql2pgsql.model.ColumnMetadata;
import com.sync.mysql2pgsql.model.TableMetadata;
import com.sync.mysql2pgsql.repository.MetadataRepository;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.stereotype.Service;

import javax.sql.DataSource;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.sql.*;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.List;
import java.util.Locale;
import java.util.Objects;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;

@Slf4j
@Service
public class DataCheckService {

    private static final ObjectMapper JSON_MAPPER = new ObjectMapper();

    private final DataSource sourceDataSource;
    private final DataSource targetDataSource;
    private final SyncProperties syncProperties;
    private final MetadataRepository metadataRepository;
    private final SourceDatabaseDialect sourceDialect;
    private final TargetDatabaseDialect targetDialect;
    private final UpsertHandler upsertHandler;
    private final int maxConcurrency;

    public DataCheckService(@Qualifier("sourceDataSource") DataSource sourceDataSource,
                            @Qualifier("targetDataSource") DataSource targetDataSource,
                            SyncProperties syncProperties,
                            MetadataRepository metadataRepository,
                            SourceDatabaseDialect sourceDialect,
                            TargetDatabaseDialect targetDialect,
                            Integer maxConcurrency) {
        this.sourceDataSource = sourceDataSource;
        this.targetDataSource = targetDataSource;
        this.syncProperties = syncProperties;
        this.metadataRepository = metadataRepository;
        this.sourceDialect = sourceDialect;
        this.targetDialect = targetDialect;
        this.upsertHandler = targetDialect.getUpsertHandler();
        this.maxConcurrency = maxConcurrency;
    }

    /**
     * 按连接池允许的并发度核对表数据。
     */
    public DataCheckResult checkData(List<TableMetadata> tables) {
        List<TableMetadata> tablesWithKey = tables.stream().filter(TableMetadata::isHasPrimaryKey).toList();
        log.info("开始数据核对，共 {} 个有主键表", tablesWithKey.size());
        DataSyncService.TableWriteOrder writeOrder = DataSyncService.orderTableWrites(
                sourceDataSource, sourceDialect, targetDialect, tablesWithKey);

        AtomicInteger totalDiffsFound = new AtomicInteger();
        AtomicInteger totalDiffsFixed = new AtomicInteger();

        try (ExecutorService executor = Executors.newFixedThreadPool(maxConcurrency)) {
            writeOrder.execute(executor, tablesWithKey, table -> () -> {
                try {
                    CheckResult result = checkTableData(table);
                    totalDiffsFound.addAndGet(result.diffsFound);
                    totalDiffsFixed.addAndGet(result.diffsFixed);
                } catch (Exception e) {
                    log.error("核对表失败: {}", table.getFullSourceName(), e);
                    if (targetDialect.requiresCompleteSync()) {
                        throw e;
                    }
                }
                return null;
            }, error -> {
                if (targetDialect.requiresCompleteSync()) {
                    throw new IllegalStateException("数据核对失败", error.getCause());
                }
                log.error("等待数据核对任务完成时出错", error);
            });
        }

        log.info("数据核对完成，总计发现 {} 处差异，已修复 {}", totalDiffsFound.get(), totalDiffsFixed.get());
        return new DataCheckResult(totalDiffsFound.get(), totalDiffsFixed.get());
    }

    private CheckResult checkTableData(TableMetadata table) throws SQLException {
        List<String> keys = table.getPrimaryKeyColumns();
        if (keys.isEmpty()) {
            throw new SQLException("无法获取表 " + table.getFullSourceName() + " 的主键列");
        }

        // 使用方言生成核对查询 SQL
        String sourceSql = sourceDialect.buildCheckQuerySql(table);

        boolean checkAutomaticTimestamps = syncProperties.usesPostgreSqlKdts();
        List<ColumnMetadata> checkedColumns = table.getColumns().stream()
                .filter(column -> column.getGenerationExpression() == null
                        && (checkAutomaticTimestamps || column.getOnUpdateExpression() == null))
                .toList();

        CheckResult result = new CheckResult();
        long startTime = System.currentTimeMillis();
        log.info("开始核对表 {} -> {}", table.getFullSourceName(), table.getFullTargetName());

        try (Connection sourceConn = sourceDataSource.getConnection();
             Connection targetConn = targetDataSource.getConnection();
             Statement sourceStmt = sourceConn.createStatement(ResultSet.TYPE_FORWARD_ONLY, ResultSet.CONCUR_READ_ONLY)) {

            // 使用方言配置流式读取
            sourceDialect.configureCheckStatement(sourceStmt);

            targetConn.setAutoCommit(false);
            try {
                try (ResultSet sourceRows = sourceStmt.executeQuery(sourceSql)) {
                    if (canCompareOrderedKeys(table)) {
                        checkByOrderedKey(targetConn, table, sourceRows, checkedColumns, result);
                    } else {
                        checkByKeyLookup(targetConn, table, sourceRows, checkedColumns, result);
                    }
                }
                targetConn.commit();
            } catch (SQLException | RuntimeException e) {
                try {
                    targetConn.rollback();
                } catch (SQLException rollbackFailure) {
                    e.addSuppressed(rollbackFailure);
                }
                throw e;
            }

            metadataRepository.updateLastCheckTime(table.getSourceDatabase(), table.getSourceTable());
        }

        log.info("表 {} 核对完成，读取 {} 行，发现 {} 处差异，已修复 {} 处，耗时 {} 毫秒",
                table.getFullSourceName(), result.rowsChecked, result.diffsFound, result.diffsFixed,
                System.currentTimeMillis() - startTime);
        return result;
    }

    private boolean canCompareOrderedKeys(TableMetadata table) {
        if (table.getPrimaryKeyColumns().size() != 1) {
            return false;
        }
        String key = table.getPrimaryKeyColumns().getFirst();
        return table.getColumns().stream()
                .filter(column -> key.equals(column.getColumnName()))
                .map(ColumnMetadata::getDataType)
                .filter(Objects::nonNull)
                .anyMatch(type -> switch (type.toUpperCase(Locale.ROOT)) {
                    case "TINYINT", "SMALLINT", "MEDIUMINT", "INT", "INTEGER", "BIGINT",
                         "TINYINT UNSIGNED", "SMALLINT UNSIGNED", "MEDIUMINT UNSIGNED", "INT UNSIGNED",
                         "INTEGER UNSIGNED", "BIGINT UNSIGNED" -> true;
                    default -> false;
                });
    }

    private void checkByOrderedKey(Connection targetConn, TableMetadata table, ResultSet sourceRows,
                                   List<ColumnMetadata> checkedColumns, CheckResult result) throws SQLException {
        String key = table.getPrimaryKeyColumns().getFirst();
        String targetSql = targetDialect.buildSelectAllSql(table, key);
        try (Statement targetStmt = targetConn.createStatement()) {
            targetStmt.setFetchSize(syncProperties.getSettings().getCheckBatchSize());
            try (ResultSet targetRows = targetStmt.executeQuery(targetSql)) {
                boolean targetHasRow = targetRows.next();
                while (sourceRows.next()) {
                    BigDecimal sourceKey = sourceRows.getBigDecimal(key);
                    while (targetHasRow && sourceKey.compareTo(targetRows.getBigDecimal(key)) > 0) {
                        log.warn("源数据缺失记录: {} PK={}", table.getFullSourceName(), targetRows.getObject(key));
                        targetHasRow = targetRows.next();
                    }
                    boolean matches = targetHasRow && sourceKey.compareTo(targetRows.getBigDecimal(key)) == 0;
                    checkSourceRow(targetConn, table, sourceRows, matches ? targetRows : null, checkedColumns, result);
                    if (matches) {
                        targetHasRow = targetRows.next();
                    }
                }
            }
        }
    }

    private void checkByKeyLookup(Connection targetConn, TableMetadata table, ResultSet sourceRows,
                                  List<ColumnMetadata> checkedColumns, CheckResult result) throws SQLException {
        // 两端对字符串等类型的排序可能不同，直接以目标主键等值查询。
        String targetTable = targetDialect.quoteIdentifier(table.getTargetSchema()) + "."
                + targetDialect.quoteIdentifier(table.getTargetTable());
        String predicate = targetDialect.buildPrimaryKeyPredicate(targetConn, table);
        String targetSql = "SELECT * FROM " + targetTable + " WHERE " + predicate;
        try (PreparedStatement targetStmt = targetConn.prepareStatement(targetSql)) {
            while (sourceRows.next()) {
                targetDialect.bindPrimaryKey(targetStmt, table, sourceRows);
                try (ResultSet targetRows = targetStmt.executeQuery()) {
                    checkSourceRow(targetConn, table, sourceRows, targetRows.next() ? targetRows : null,
                            checkedColumns, result);
                }
            }
        }
    }

    private void checkSourceRow(Connection targetConn, TableMetadata table, ResultSet sourceRow, ResultSet targetRow,
                                List<ColumnMetadata> checkedColumns, CheckResult result) throws SQLException {
        result.rowsChecked++;
        if (result.rowsChecked % 10000 == 0) {
            log.info("表 {} 已核对 {} 行，发现 {} 处差异",
                    table.getFullSourceName(), result.rowsChecked, result.diffsFound);
        }
        if (targetRow == null) {
            log.warn("目标缺少记录: {} PK={}", table.getFullSourceName(), recordKey(table, sourceRow));
            upsertHandler.executeUpsert(targetConn, table, sourceRow);
            result.diffsFound++;
            result.diffsFixed++;
            return;
        }

        int differences = 0;
        for (ColumnMetadata column : checkedColumns) {
            String name = column.getColumnName();
            Object sourceValue = readComparisonValue(sourceRow, column, true);
            if (sourceValue instanceof String text) {
                sourceValue = targetDialect.normalizeSourceText(text);
            }
            Object targetValue = readComparisonValue(targetRow, column, false);
            if (!isEffectivelyEqual(sourceValue, targetValue, column)) {
                metadataRepository.logCheckDiff(table.getSourceDatabase(), table.getSourceTable(),
                        recordKey(table, sourceRow), name, printableValue(sourceValue), printableValue(targetValue));
                differences++;
            }
        }

        if (differences > 0) {
            upsertHandler.executeUpsert(targetConn, table, sourceRow);
            result.diffsFound += differences;
            result.diffsFixed += differences;
        }
    }

    private String recordKey(TableMetadata table, ResultSet row) throws SQLException {
        List<String> values = new ArrayList<>();
        for (String key : table.getPrimaryKeyColumns()) {
            values.add(String.valueOf(printableValue(row.getObject(key))));
        }
        return values.size() == 1 ? values.getFirst() : values.toString();
    }

    private Object printableValue(Object value) {
        return value instanceof byte[] bytes ? HexFormat.of().formatHex(bytes) : value;
    }

    private Object readComparisonValue(ResultSet row, ColumnMetadata column, boolean source) throws SQLException {
        String name = column.getColumnName();
        String dataType = column.getDataType();
        if (dataType == null) {
            return row.getObject(name);
        }
        return switch (dataType.toUpperCase(Locale.ROOT)) {
            case "JSON", "ENUM", "SET" -> row.getString(name);
            case "TINYINT UNSIGNED", "SMALLINT UNSIGNED", "MEDIUMINT UNSIGNED", "INT UNSIGNED",
                 "INTEGER UNSIGNED", "BIGINT UNSIGNED" -> row.getBigDecimal(name);
            case "BINARY", "VARBINARY" -> readBinaryValue(row, name, source);
            case "TINYBLOB", "BLOB", "MEDIUMBLOB", "LONGBLOB" -> row.getBytes(name);
            case "BIT" -> source ? row.getObject(name) : row.getString(name);
            case "TIMESTAMP" -> syncProperties.usesPostgreSqlKdts()
                    ? row.getObject(name, LocalDateTime.class) : row.getObject(name);
            default -> row.getObject(name);
        };
    }

    private byte[] readBinaryValue(ResultSet row, String column, boolean source) throws SQLException {
        if (source || row.getObject(column) instanceof byte[]) {
            return row.getBytes(column);
        }
        String text = row.getString(column);
        if (text != null && (text.startsWith("0x") || text.startsWith("0X"))) {
            return HexFormat.of().parseHex(text.substring(2));
        }
        return row.getBytes(column);
    }

    private boolean isEffectivelyEqual(Object source, Object target, ColumnMetadata column) {
        if (Objects.deepEquals(source, target)) {
            return true;
        }
        if (source == null || target == null) {
            return false;
        }
        if (source instanceof Number sourceNumber && target instanceof Number targetNumber) {
            if (sourceNumber instanceof Float || sourceNumber instanceof Double
                    || targetNumber instanceof Float || targetNumber instanceof Double) {
                return Double.compare(sourceNumber.doubleValue(), targetNumber.doubleValue()) == 0;
            }
            return new BigDecimal(sourceNumber.toString()).compareTo(new BigDecimal(targetNumber.toString())) == 0;
        }
        if (source instanceof LocalDateTime time && target instanceof Timestamp timestamp) {
            return time.equals(timestamp.toLocalDateTime());
        }
        if ("BIT".equalsIgnoreCase(column.getDataType()) && target instanceof String bits) {
            String sourceBits = switch (source) {
                case byte[] bytes -> new BigInteger(1, bytes).toString(2);
                case Boolean value -> value ? "1" : "0";
                case Number value -> Long.toBinaryString(value.longValue());
                default -> source.toString();
            };
            String targetBits = switch (bits) {
                case "t", "true" -> "1";
                case "f", "false" -> "0";
                default -> bits;
            };
            return sourceBits.replaceFirst("^0+(?!$)", "").equals(targetBits.replaceFirst("^0+(?!$)", ""));
        }
        if ("JSON".equalsIgnoreCase(column.getDataType())) {
            try {
                return JSON_MAPPER.readTree(source.toString()).equals(JSON_MAPPER.readTree(target.toString()));
            } catch (JsonProcessingException e) {
                return source.toString().equals(target.toString());
            }
        }
        if (source instanceof String sourceText && target instanceof String targetText) {
            return sourceText.replace("\0", "").trim().equals(targetText.trim());
        }
        return false;
    }

    private static class CheckResult {
        long rowsChecked;
        int diffsFound;
        int diffsFixed;
    }

    public static class DataCheckResult {
        public final int totalDiffsFound;
        public final int totalDiffsFixed;

        public DataCheckResult(int totalDiffsFound, int totalDiffsFixed) {
            this.totalDiffsFound = totalDiffsFound;
            this.totalDiffsFixed = totalDiffsFixed;
        }
    }
}
