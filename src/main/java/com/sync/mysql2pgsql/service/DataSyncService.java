package com.sync.mysql2pgsql.service;

import com.sync.mysql2pgsql.config.SyncProperties;
import com.sync.mysql2pgsql.dialect.SourceDatabaseDialect;
import com.sync.mysql2pgsql.dialect.TargetDatabaseDialect;
import com.sync.mysql2pgsql.handler.InsertHandler;
import com.sync.mysql2pgsql.handler.UpsertHandler;
import com.sync.mysql2pgsql.model.ColumnMetadata;
import com.sync.mysql2pgsql.model.TableMetadata;
import com.sync.mysql2pgsql.repository.MetadataRepository;
import com.sync.mysql2pgsql.util.TableStatsUtils;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.stereotype.Service;

import javax.sql.DataSource;
import java.sql.*;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.stream.Collectors;

@Slf4j
@Service
public class DataSyncService {

    private final DataSource sourceDataSource;
    private final DataSource targetDataSource;
    private final SyncProperties syncProperties;
    private final MetadataRepository metadataRepository;
    private final int maxConcurrency;

    // 新增：抽象接口
    private final SourceDatabaseDialect sourceDialect;
    private final TargetDatabaseDialect targetDialect;
    private final InsertHandler insertHandler;
    private final UpsertHandler upsertHandler;

    public DataSyncService(@Qualifier("sourceDataSource") DataSource sourceDataSource,
                           @Qualifier("targetDataSource") DataSource targetDataSource,
                           SyncProperties syncProperties,
                           MetadataRepository metadataRepository,
                           Integer maxConcurrency,
                           SourceDatabaseDialect sourceDialect,
                           TargetDatabaseDialect targetDialect) {
        this.sourceDataSource = sourceDataSource;
        this.targetDataSource = targetDataSource;
        this.syncProperties = syncProperties;
        this.metadataRepository = metadataRepository;
        this.maxConcurrency = maxConcurrency;
        this.sourceDialect = sourceDialect;
        this.targetDialect = targetDialect;
        this.insertHandler = targetDialect.getInsertHandler();
        this.upsertHandler = targetDialect.getUpsertHandler();

        log.info("DataSyncService 初始化: 最大并发任务数 = {}", maxConcurrency);
        log.info("使用 InsertHandler: {}", insertHandler.getName());
        log.info("使用 UpsertHandler: {}", upsertHandler.getName());
    }

    /**
     * 全量数据同步（使用固定大小线程池，大小=连接池大小，支持失败重试）
     */
    public void fullSync(List<TableMetadata> tables) {
        fullSync(tables, table -> { });
    }

    /**
     * 全量数据同步，每张表同步成功后调用 onTableDone（在工作线程中并发调用，实现需线程安全）
     */
    public void fullSync(List<TableMetadata> tables, Consumer<TableMetadata> onTableDone) {
        log.info("开始全量数据同步，共 {} 个表，最大并发数 = {}", tables.size(), maxConcurrency);

        TableWriteOrder writeOrder = orderTableWrites(tables);
        List<TableMetadata> pendingTables = new ArrayList<>(writeOrder.tables());
        List<TableMetadata> failedTables = new ArrayList<>();
        int maxRetries = 3;  // 最大重试次数

        for (int attempt = 1; attempt <= maxRetries; attempt++) {
            if (pendingTables.isEmpty()) {
                break;
            }

            if (attempt > 1) {
                log.info("========================================");
                log.info("开始第 {} 次重试，待同步表数: {}", attempt, pendingTables.size());
                log.info("========================================");
            }

            failedTables.clear();
            AtomicInteger completedCount = new AtomicInteger(0);
            int totalInThisRound = pendingTables.size();

            // 使用固定大小线程池，大小=连接池大小，避免连接超时
            try (ExecutorService executor = Executors.newFixedThreadPool(maxConcurrency)) {
                writeOrder.execute(executor, pendingTables, table -> () -> {
                    try {
                        syncTableData(table, false);
                    } catch (Exception e) {
                        synchronized (failedTables) {
                            failedTables.add(table);
                        }
                        if (e instanceof SQLException sql) {
                            SQLException databaseError = sql.getNextException() == null ? sql : sql.getNextException();
                            String message = databaseError.getMessage();
                            String firstLine = message == null ? "" : message.lines().findFirst().orElse("");
                            log.error("同步表失败: {} - SQLState {}, {}", table.getFullSourceName(),
                                    databaseError.getSQLState(), firstLine);
                        } else {
                            log.error("同步表失败: {}", table.getFullSourceName(), e);
                        }
                        return null;
                    }
                    int completed = completedCount.incrementAndGet();
                    log.info("进度: {}/{} - 完成表 {}.{}", completed, totalInThisRound,
                            table.getSourceDatabase(), table.getSourceTable());
                    onTableDone.accept(table);
                    return null;
                }, error -> {
                    if (targetDialect.requiresCompleteSync()) {
                        throw new IllegalStateException("等待全量数据同步任务完成失败", error.getCause());
                    }
                    log.error("等待任务完成时出错", error);
                });
            }

            log.info("第 {} 轮同步完成: 成功 {} 个，失败 {} 个",
                    attempt, completedCount.get(), failedTables.size());

            // 准备下一轮重试
            pendingTables = new ArrayList<>(failedTables);
        }

        // 最终统计
        int totalSuccess = tables.size() - failedTables.size();
        int totalFailed = failedTables.size();

        log.info("========================================");
        log.info("全量数据同步完成: 成功 {}/{} 个表", totalSuccess, tables.size());
        if (totalFailed > 0) {
            log.error("仍有 {} 个表同步失败:", totalFailed);
            for (TableMetadata table : failedTables) {
                log.error("  - {}.{}", table.getSourceDatabase(), table.getSourceTable());
            }
        }
        log.info("========================================");
        if (totalFailed > 0 && targetDialect.requiresCompleteSync()) {
            String failedNames = failedTables.stream().map(TableMetadata::getFullSourceName)
                    .collect(Collectors.joining(", "));
            throw new IllegalStateException("全量数据同步失败，未完成的表: " + failedNames);
        }

        // 调整自增列的序列值（避免后续不带 id 插入时主键冲突）
        adjustSequences(tables);
    }

    record TableWriteOrder(List<List<TableMetadata>> stages) {
        List<TableMetadata> tables() {
            return stages.stream().flatMap(List::stream).toList();
        }

        void execute(ExecutorService executor, List<TableMetadata> selected,
                     Function<TableMetadata, Callable<Void>> task, Consumer<ExecutionException> onError) {
            try {
                for (List<TableMetadata> stage : stages) {
                    List<Callable<Void>> tasks = stage.stream().filter(selected::contains).map(task).toList();
                    for (Future<Void> future : executor.invokeAll(tasks)) {
                        try {
                            future.get();
                        } catch (ExecutionException error) {
                            onError.accept(error);
                        }
                    }
                }
            } catch (InterruptedException error) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException("等待数据同步阶段中断", error);
            }
        }
    }

    private record SourceTable(String database, String table) {
        SourceTable caseInsensitive() {
            return new SourceTable(database == null ? null : database.toLowerCase(Locale.ROOT),
                    table == null ? null : table.toLowerCase(Locale.ROOT));
        }
    }

    TableWriteOrder orderTableWrites(List<TableMetadata> tables) {
        return orderTableWrites(sourceDataSource, sourceDialect, targetDialect, tables);
    }

    static TableWriteOrder orderTableWrites(DataSource sourceDataSource, SourceDatabaseDialect sourceDialect,
                                           TargetDatabaseDialect targetDialect, List<TableMetadata> tables) {
        if (!targetDialect.requiresCompleteSync() || tables.isEmpty()) {
            return new TableWriteOrder(List.of(tables));
        }

        // 使用源方言读取外键依赖关系
        Map<String, Set<String>> dependencies;
        try (Connection sourceConn = sourceDataSource.getConnection()) {
            dependencies = sourceDialect.getForeignKeyDependencies(sourceConn, tables);
        } catch (SQLException e) {
            throw new IllegalStateException("读取源表外键依赖失败", e);
        }

        // 检查是否有外键依赖
        if (dependencies.values().stream().allMatch(Set::isEmpty)) {
            return new TableWriteOrder(List.of(tables));
        }

        // 构建表名到元数据的映射
        Map<String, TableMetadata> tableMap = new LinkedHashMap<>();
        for (TableMetadata table : tables) {
            String key = table.getSourceDatabase() + "." + table.getSourceTable();
            tableMap.put(key, table);
        }

        // 拓扑排序：按依赖关系分阶段
        Map<String, Set<String>> remaining = new LinkedHashMap<>(dependencies);
        List<List<TableMetadata>> stages = new ArrayList<>();

        while (!remaining.isEmpty()) {
            // 找出没有依赖的表（父表都已处理）
            List<String> ready = remaining.entrySet().stream()
                    .filter(entry -> entry.getValue().isEmpty())
                    .map(Map.Entry::getKey)
                    .toList();

            if (ready.isEmpty()) {
                // 存在循环依赖或自引用
                String dependentTables = remaining.keySet().stream()
                        .map(tableMap::get)
                        .map(TableMetadata::getFullSourceName)
                        .collect(Collectors.joining(", "));
                throw new IllegalStateException("源表存在循环或自引用外键，无法按依赖顺序同步: " + dependentTables);
            }

            // 添加这一批可以写入的表
            stages.add(ready.stream().map(tableMap::get).toList());

            // 从待处理列表中移除已处理的表
            ready.forEach(remaining::remove);

            // 从其他表的依赖中移除已处理的表
            remaining.values().forEach(parents -> parents.removeAll(ready));
        }

        return new TableWriteOrder(stages);
    }

    /**
     * 把同步表上自增列（identity / serial）的序列调到目标表当前最大值
     * 全量同步、增量同步、数据核对写入时都带着源数据的 id，目标库需要单独推进序列；
     * 不调的话，之后不带 id 插入会从旧序列值取号，和已有 id 冲突（duplicate key）
     * 调用时机：全量同步结束时；SyncOrchestrator 在数据核对之后、每轮增量循环之后
     */
    public void adjustSequences(List<TableMetadata> tables) {
        if (tables.isEmpty()) {
            return;
        }
        log.info("开始调整自增列的序列值...");
        try (Connection targetConn = targetDataSource.getConnection()) {
            targetConn.setAutoCommit(true);
            // 委托给目标方言处理序列调整
            targetDialect.adjustOwnedSequences(targetConn, tables);
        } catch (SQLException e) {
            if (targetDialect.requiresCompleteSync()) {
                throw new IllegalStateException("调整目标库自增列失败", e);
            }
            log.error("调整序列值时发生错误", e);
        }
    }

    /**
     * 同步单个表的数据
     */
    TableSyncResult syncTableChanges(TableMetadata table) throws SQLException {
        return syncTableData(table, true);
    }

    record TableSyncResult(long totalRows, boolean fullPrimaryKeyScan) { }

    private TableSyncResult syncTableData(TableMetadata table, boolean incremental) throws SQLException {
        String sourceTable = table.getFullSourceName();
        String targetTable = targetDialect.quoteIdentifier(table.getTargetSchema()) + "." +
                             targetDialect.quoteIdentifier(table.getTargetTable());
        boolean canTrackNumericId = supportsNumericWatermark(table);
        Long startId = incremental && canTrackNumericId ? table.getLastSyncId() : null;

        log.info("{}表数据: {} -> {}，起始主键: {}", incremental ? "增量同步" : "全量同步",
                sourceTable, targetTable, startId);

        try (Connection sourceConn = sourceDataSource.getConnection();
             Connection targetConn = targetDataSource.getConnection()) {

            // 手动提交：有主键表每批提交一次；无主键表 TRUNCATE 和全部写入一起提交；出错回滚。
            // 只 setAutoCommit(false) 而不 commit 的话，连接归还连接池时 HikariCP 会回滚，写入全部丢失
            targetConn.setAutoCommit(false);
            long startTime = System.currentTimeMillis();

            // 动态查询表的平均行大小，根据行宽度调整批次大小
            // 关键：embedding表等宽表每行几KB甚至几十KB，窄表只有几百字节
            long avgRowSize = TableStatsUtils.getAverageRowSize(sourceConn, sourceTable);
            int pageSizeForRead = TableStatsUtils.calculatePageSize(avgRowSize);

            log.info("【数据量分析】表 {} 平均行大小: {} bytes，动态批次大小: {} 行",
                     sourceTable, avgRowSize, pageSizeForRead);

            long totalCount;
            Long maxId = null;

            try {
                if (table.isHasPrimaryKey()) {
                    // 有主键：按全部主键列 keyset 分页，每批提交
                    KeysetSyncResult keyset = syncByPrimaryKey(sourceConn, targetConn, table,
                            sourceTable, pageSizeForRead, startId, canTrackNumericId);
                    totalCount = keyset.totalRows();
                    maxId = keyset.maxNumericId();
                } else {
                    // 无主键：整表流式读取，分批写入，最后一次提交
                    boolean replace = syncProperties.getSettings().isTruncateNoPkTables()
                            || (!incremental && targetDialect.requiresCompleteSync());
                    totalCount = syncWithoutPrimaryKey(sourceConn, targetConn, table, sourceTable, replace);
                }
            } catch (SQLException | RuntimeException e) {
                // 回滚当前未提交的部分；有主键表已提交的批次保留（UPSERT 幂等，重试时覆盖）
                rollbackQuietly(targetConn, sourceTable);
                throw e;
            }

            // 更新元数据（只有单列数字主键才有 lastSyncId，供增量同步使用）
            if (!Objects.equals(maxId, table.getLastSyncId())) {
                metadataRepository.updateLastSyncId(
                        table.getSourceDatabase(),
                        table.getSourceTable(),
                        maxId);
                table.setLastSyncId(maxId);
            }

            log.info("表 {} 同步完成，共 {} 条记录，最大ID: {}，耗时 {} ms",
                    sourceTable, totalCount, maxId, System.currentTimeMillis() - startTime);

            // 数据同步完成后，处理延迟的默认值（列引用）
            if (!incremental) {
                applyDeferredDefaults(targetConn, table);
            }
            return new TableSyncResult(totalCount, incremental && table.isHasPrimaryKey() && !canTrackNumericId);
        }
    }

    private boolean supportsNumericWatermark(TableMetadata table) {
        if (!table.isHasPrimaryKey() || table.getPrimaryKeyColumns().size() != 1) {
            return false;
        }
        String primaryKey = table.getPrimaryKeyColumns().getFirst();
        return table.getColumns().stream().anyMatch(column -> primaryKey.equals(column.getColumnName())
                && supportsNumericWatermark(column.getDataType()));
    }

    private boolean supportsNumericWatermark(String sourceType) {
        if (sourceType == null) {
            return false;
        }
        return switch (sourceType.toUpperCase(Locale.ROOT)) {
            case "TINYINT", "SMALLINT", "MEDIUMINT", "INT", "INTEGER", "BIGINT",
                 "TINYINT UNSIGNED", "SMALLINT UNSIGNED", "MEDIUMINT UNSIGNED", "INT UNSIGNED",
                 "INTEGER UNSIGNED" -> true;
            default -> false;
        };
    }

    /**
     * 应用延迟的默认值（处理包含列引用的默认值表达式）
     */
    private void applyDeferredDefaults(Connection conn, TableMetadata table) {
        List<ColumnMetadata> deferredColumns = table.getColumns().stream()
                .filter(col -> col.getDeferredDefaultExpression() != null && col.getGenerationExpression() == null)
                .collect(Collectors.toList());

        if (deferredColumns.isEmpty()) {
            return;
        }

        log.info("表 {}.{} 开始处理 {} 个延迟的默认值（列引用）",
                table.getTargetSchema(), table.getTargetTable(), deferredColumns.size());

        // 连接处于手动提交模式：每条 UPDATE 单独提交；失败时回滚，
        // 否则 PostgreSQL 事务进入 aborted 状态，后续列的 UPDATE 全部失败
        for (ColumnMetadata column : deferredColumns) {
            String updateSql = buildDeferredDefaultUpdate(table, column);
            try {
                try (Statement stmt = conn.createStatement()) {
                    int updated = stmt.executeUpdate(updateSql);
                    conn.commit();
                    if (updated > 0) {
                        log.info("列 {}.{}.{} 应用延迟默认值成功，更新 {} 行",
                                table.getTargetSchema(), table.getTargetTable(),
                                column.getColumnName(), updated);
                    }
                }
            } catch (SQLException e) {
                rollbackQuietly(conn, table.getSourceDatabase() + "." + table.getSourceTable());
                log.warn("应用列 {}.{}.{} 的延迟默认值失败: {}，SQL: {}",
                        table.getTargetSchema(), table.getTargetTable(),
                        column.getColumnName(), e.getMessage(), updateSql);
            }
        }
    }

    /**
     * 构建延迟默认值的 UPDATE 语句
     */
    private String buildDeferredDefaultUpdate(TableMetadata table, ColumnMetadata column) {
        String expression = column.getDeferredDefaultExpression();
        // 转换 MySQL 表达式为 PostgreSQL 语法
        String pgExpression = convertMySQLExpressionToPG(expression);

        return String.format(
                "UPDATE %s.%s SET %s = %s WHERE %s IS NULL",
                targetDialect.quoteIdentifier(table.getTargetSchema()),
                targetDialect.quoteIdentifier(table.getTargetTable()),
                targetDialect.quoteIdentifier(column.getColumnName()),
                pgExpression,
                targetDialect.quoteIdentifier(column.getColumnName())
        );
    }

    /**
     * 转换 MySQL 表达式为 PostgreSQL 语法
     */
    private String convertMySQLExpressionToPG(String mysqlExpr) {
        if (mysqlExpr == null || mysqlExpr.trim().isEmpty()) {
            return "NULL";
        }

        String expr = mysqlExpr.trim();

        // 移除外层括号
        if (expr.startsWith("(") && expr.endsWith(")")) {
            expr = expr.substring(1, expr.length() - 1).trim();
        }

        // 移除反引号，替换为双引号（PostgreSQL 标识符）
        // 匹配 `column_name` 格式
        expr = expr.replaceAll("`([^`]+)`", "\"$1\"");

        // 移除剩余的反引号
        expr = expr.replace("`", "\"");

        // 转换常见的 MySQL 函数为 PostgreSQL 函数
        // CONCAT(a, b) -> a || b
        expr = expr.replaceAll("CONCAT\\s*\\(([^,]+),\\s*([^)]+)\\)", "($1 || $2)");

        // 其他可以根据需要添加更多转换规则

        return expr;
    }

    /**
     * 有主键表的同步结果
     */
    private record KeysetSyncResult(long totalRows, Long maxNumericId) { }

    /**
     * 有主键表：按全部主键列 keyset 分页，每批写入后提交
     * - SQL：SELECT * ... WHERE 主键 > 上一批最后一行的主键 ORDER BY 主键 LIMIT n（第一批不带 WHERE）
     * - 复合主键 (a, b) 展开成 a > ? OR (a = ? AND b > ?)，主键值用参数绑定，兼容非数字主键
     * - 比较和排序都在 MySQL 里做，排序规则一致，不会漏行
     * - 是否读完按本批读到的行数判断：ON CONFLICT DO NOTHING 冲突时影响行数为 0，不能用写入行数判断
     */
    private KeysetSyncResult syncByPrimaryKey(Connection sourceConn, Connection targetConn,
                                              TableMetadata table, String sourceTable,
                                              int pageSize, Long startId,
                                              boolean canTrackNumericId) throws SQLException {
        List<String> pkColumns = table.getPrimaryKeyColumns();
        if (pkColumns.isEmpty()) {
            throw new SQLException("无法获取表 " + sourceTable + " 的主键列");
        }

        // 使用方言生成 keyset 分页 SQL
        String firstSql = sourceDialect.buildKeysetQuerySql(table, true);
        String nextSql = sourceDialect.buildKeysetQuerySql(table, false);
        int writeBatchSize = syncProperties.getSettings().getBatchSize();

        log.info("【分批读取】表 {} 主键 ({})，keyset 分页，每批 {} 条",
                sourceTable, String.join(", ", pkColumns), pageSize);

        Object[] lastKey = startId == null ? null : new Object[]{startId};
        long totalRows = 0;
        int batchNumber = 0;
        while (true) {
            batchNumber++;
            int rowsRead = 0;
            int affected;
            // TYPE_SCROLL_INSENSITIVE：handler 读完后用 last() 取本批行数和最后一行的主键
            try (PreparedStatement stmt = sourceConn.prepareStatement(lastKey == null ? firstSql : nextSql,
                    ResultSet.TYPE_SCROLL_INSENSITIVE, ResultSet.CONCUR_READ_ONLY)) {

                // 绑定参数
                if (lastKey == null) {
                    // 首批查询：只有 LIMIT 参数
                    stmt.setInt(1, pageSize);
                } else {
                    // 后续批次：先绑定 keyset 参数，再绑定 LIMIT
                    sourceDialect.bindKeysetParameters(stmt, lastKey);
                    stmt.setInt(lastKey.length * (lastKey.length + 1) / 2 + 1, pageSize);
                }

                try (ResultSet rs = stmt.executeQuery()) {
                    affected = upsertHandler.executeBatchUpsert(targetConn, table, rs, writeBatchSize);
                    if (rs.last()) {
                        rowsRead = rs.getRow();
                        Object[] key = new Object[pkColumns.size()];
                        for (int k = 0; k < pkColumns.size(); k++) {
                            key[k] = rs.getObject(pkColumns.get(k));
                        }
                        if (lastKey != null && Arrays.deepEquals(lastKey, key)) {
                            // 防御：主键值回绑后比较结果异常时会原地打转，直接报错而不是死循环
                            throw new SQLException("keyset 分页未推进，最后一行主键仍为 " + Arrays.deepToString(key));
                        }
                        lastKey = key;
                    }
                }
            }
            targetConn.commit();
            totalRows += rowsRead;

            log.info("【分批读取】表 {} 第 {} 批已提交，读取 {} 行，写入影响 {} 行，累计 {} 行",
                    sourceTable, batchNumber, rowsRead, affected, totalRows);

            if (rowsRead < pageSize) {
                break;  // 本批不满一页，说明已读完
            }
        }

        Long maxNumericId = canTrackNumericId && lastKey != null ? toLongOrNull(lastKey[0]) : null;
        return new KeysetSyncResult(totalRows, maxNumericId);
    }

    /**
     * 整数主键值转 Long；其他类型（字符串、日期、超出 long 范围的无符号 BIGINT 等）返回 null
     */
    private Long toLongOrNull(Object value) {
        if (value instanceof Long || value instanceof Integer || value instanceof Short || value instanceof Byte) {
            return ((Number) value).longValue();
        }
        if (value instanceof java.math.BigInteger big && big.bitLength() < 64) {
            return big.longValue();
        }
        return null;
    }

    /**
     * 无主键表：整表一次流式读取，分批写入，TRUNCATE 和全部写入在同一个事务里提交
     * - 不分页：没有主键时 LIMIT/OFFSET 没有确定顺序，跨页可能漏行或重复
     * - 流式：MySQL 驱动只有 TYPE_FORWARD_ONLY + CONCUR_READ_ONLY + fetchSize = Integer.MIN_VALUE 时逐行读取，
     *   否则会把整张表缓存进内存
     * - 同一事务：写入失败回滚后，目标表保持 TRUNCATE 之前的数据
     */
    private long syncWithoutPrimaryKey(Connection sourceConn, Connection targetConn,
                                       TableMetadata table, String sourceTable, boolean replace) throws SQLException {
        int writeBatchSize = syncProperties.getSettings().getBatchSize();

        // 使用方言生成查询 SQL
        String selectSql = sourceDialect.buildStreamingQuerySql(table);

        if (replace) {
            truncateTable(targetConn, table);
        }
        log.info("【流式读取】表 {} 无主键，整表流式读取，每 {} 条写入一次", sourceTable, writeBatchSize);

        long rows;
        try (Statement stmt = sourceConn.createStatement(ResultSet.TYPE_FORWARD_ONLY, ResultSet.CONCUR_READ_ONLY)) {
            // 使用方言配置流式读取
            sourceDialect.configureStreamingStatement(stmt);

            try (ResultSet rs = stmt.executeQuery(selectSql)) {
                rows = insertHandler.executeBatchInsert(targetConn, table, rs, writeBatchSize);
            }
        }
        targetConn.commit();
        log.info("【流式读取】表 {} 完成并提交，共 {} 条记录", sourceTable, rows);
        return rows;
    }

    /**
     * 回滚当前事务；回滚本身失败只记 WARN，原始异常由调用方继续往上抛
     */
    private void rollbackQuietly(Connection conn, String sourceTable) {
        try {
            conn.rollback();
        } catch (SQLException e) {
            log.warn("表 {} 回滚失败: {}", sourceTable, e.toString());
        }
    }

    /**
     * 查询表的平均行大小（字节）
     * 通过 information_schema.TABLES 获取表的数据大小和行数，计算平均行大小
     */
    private long getAverageRowSize(Connection conn, String tableName) {
        // 解析数据库名和表名
        String[] parts = tableName.split("\\.");
        if (parts.length != 2) {
            log.warn("表名格式不正确: {}, 无法查询行大小", tableName);
            return -1;
        }

        String dbName = parts[0];
        String tblName = parts[1];

        String sql = "SELECT " +
                     "  TABLE_ROWS, " +
                     "  DATA_LENGTH, " +
                     "  AVG_ROW_LENGTH " +
                     "FROM information_schema.TABLES " +
                     "WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ?";

        try (PreparedStatement stmt = conn.prepareStatement(sql)) {
            stmt.setString(1, dbName);
            stmt.setString(2, tblName);

            try (ResultSet rs = stmt.executeQuery()) {
                if (rs.next()) {
                    long tableRows = rs.getLong("TABLE_ROWS");
                    long dataLength = rs.getLong("DATA_LENGTH");
                    long avgRowLength = rs.getLong("AVG_ROW_LENGTH");

                    log.debug("表 {} 统计信息 - 行数: {}, 数据大小: {} bytes, 平均行大小: {} bytes",
                             tableName, tableRows, dataLength, avgRowLength);

                    return avgRowLength;
                }
            }
        } catch (SQLException e) {
            log.warn("查询表 {} 行大小失败: {}", tableName, e.getMessage());
        }

        return -1;
    }

    /**
     * 根据表的平均行大小动态计算批次大小
     * 目标：每批数据量控制在 2-3 MB 以内（远小于 4MB 限制）
     * 策略：
     * - 如果行大小 < 1KB：5000行/批（约 5MB，但留有余地）
     * - 如果行大小 1-10KB：1000行/批（约 1-10MB，安全范围）
     * - 如果行大小 10-50KB：200行/批（约 2-10MB）
     * - 如果行大小 50-100KB：100行/批（约 5-10MB）
     * - 如果行大小 > 100KB：50行/批（约 5MB+）
     */
    private int calculatePageSize(long avgRowSize) {
        if (avgRowSize < 0) {
            // 查询失败，使用默认值
            return 5000;
        } else if (avgRowSize < 1024) {
            // 小于 1KB/行
            return 5000;
        } else if (avgRowSize < 10 * 1024) {
            // 1-10KB/行
            return 1000;
        } else if (avgRowSize < 50 * 1024) {
            // 10-50KB/行
            return 200;
        } else if (avgRowSize < 100 * 1024) {
            // 50-100KB/行
            return 100;
        } else {
            // > 100KB/行
            return 50;
        }
    }

    /**
     * 清空表（用于无主键表的全量重载）
     */
    private void truncateTable(Connection conn, TableMetadata table) throws SQLException {
        String sql = targetDialect.buildTruncateSql(table.getTargetSchema(), table.getTargetTable());

        try (Statement stmt = conn.createStatement()) {
            stmt.execute(sql);
            log.info("表 {}.{} 已清空（无主键表全量重载）", table.getTargetSchema(), table.getTargetTable());
        }
    }
}
