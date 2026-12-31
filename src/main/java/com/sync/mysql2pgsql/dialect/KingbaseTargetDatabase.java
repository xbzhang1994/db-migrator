package com.sync.mysql2pgsql.dialect;

import com.kingbase8.Driver;
import com.sync.mysql2pgsql.config.SyncProperties;
import com.sync.mysql2pgsql.util.SqlUtils;
import lombok.extern.slf4j.Slf4j;

import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.Properties;
import java.util.function.BooleanSupplier;

@Slf4j
public final class KingbaseTargetDatabase {
    private static final String JDBC_PREFIX = "jdbc:kingbase8://";
    private static final String DATABASE_DEFAULT = """
            SELECT pg_catalog.pg_encoding_to_char(encoding), daticulocale, datcollate
            FROM pg_catalog.pg_database WHERE datname = pg_catalog.current_database()
            """;
    private static final String ENCODING = "UTF8";
    private static final String COLLATION = "utf8_general_ci";

    private KingbaseTargetDatabase() {
    }

    static void prepare(SyncProperties.DataSourceProperties config, SyncProperties.Kingbase settings,
                        BooleanSupplier hasSyncState) throws SQLException {
        String url = config.getUrl();
        if (url == null || !url.startsWith(JDBC_PREFIX) || !"com.kingbase8.Driver".equals(config.getDriverClassName())) {
            throw new IllegalArgumentException("KingbaseES 目标要求 sync.target.url 使用 jdbc:kingbase8://，"
                    + "并将 sync.target.driver-class-name 配置为 com.kingbase8.Driver");
        }
        if (!settings.isRequireUtf8GeneralCi()) {
            return;
        }

        Connection connection;
        try {
            connection = DriverManager.getConnection(url, config.getUsername(), config.getPassword());
        } catch (SQLException error) {
            // 只处理初次连接时明确返回的“数据库不存在”，认证失败、权限和网络错误原样上抛。
            if (!settings.isAutoCreateDatabase() || !"3D000".equals(error.getSQLState())) {
                throw error;
            }
            // 同名新库会命中原来的增量标识。须在建库前拦截，否则重启后将无法区分新旧库。
            if (hasSyncState.getAsBoolean()) {
                throw new SQLException("金仓目标库不存在，但 H2 已有目标绑定或同步进度，已停止自动建库。"
                        + "请检查目标地址。如需全量迁入新库，请将 sync.kingbase.metadata-url 指向新的 H2 文件。",
                        error.getSQLState(), error);
            }
            createFromMaintenanceDatabase(config, settings.getMaintenanceDatabase());
            connection = DriverManager.getConnection(url, config.getUsername(), config.getPassword());
        }
        try (Connection target = connection) {
            verify(target);
        }
    }

    private static void createFromMaintenanceDatabase(SyncProperties.DataSourceProperties config,
                                                       String maintenanceDatabase) throws SQLException {
        String url = config.getUrl();
        int separator = url.indexOf('/', JDBC_PREFIX.length());
        Properties connectionOptions = Driver.parseURL(url, new Properties());
        String database = connectionOptions == null ? null : Driver.database(connectionOptions);
        if (separator < 0 || database == null || database.isBlank() || database.indexOf('\0') >= 0
                || database.getBytes(StandardCharsets.UTF_8).length > 63) {
            throw new SQLException("sync.target.url 必须包含可用于建库的金仓目标数据库名");
        }
        if (maintenanceDatabase == null || maintenanceDatabase.isBlank() || maintenanceDatabase.equals(database)) {
            throw new SQLException("sync.kingbase.maintenance-database 须指定同实例中已存在的维护库");
        }
        connectionOptions.remove("DBNAME");
        if (config.getUsername() != null) {
            connectionOptions.putIfAbsent("user", config.getUsername());
        }
        if (config.getPassword() != null) {
            connectionOptions.putIfAbsent("password", config.getPassword());
        }
        String maintenanceUrl = url.substring(0, separator + 1)
                + URLEncoder.encode(maintenanceDatabase, StandardCharsets.UTF_8);
        try (Connection maintenance = DriverManager.getConnection(maintenanceUrl, connectionOptions)) {
            verifyMode(maintenance);
            create(maintenance, database);
        }
    }

    private static void create(Connection maintenance, String database) throws SQLException {
        String ddl = "CREATE DATABASE " + SqlUtils.quoteIdentifier(database) + " TEMPLATE template0 ENCODING '"
                + ENCODING + "' COLLATE " + COLLATION;
        try (Statement statement = maintenance.createStatement()) {
            statement.execute(ddl);
            log.info("创建金仓目标数据库 {}，编码 {}，排序规则 {}", database, ENCODING, COLLATION);
        } catch (SQLException error) {
            if (!"42P04".equals(error.getSQLState())) {
                throw error;
            }
            // 并发任务可能已建好同名库，重新连接后仍须校验实际配置。
        }
    }

    public static void verifyMode(Connection target) throws SQLException {
        try (Statement statement = target.createStatement();
             ResultSet result = statement.executeQuery("SHOW database_mode")) {
            if (!result.next() || !"mysql".equalsIgnoreCase(result.getString(1))) {
                throw new SQLException("MySQL → KingbaseES 要求目标实例使用 MySQL 兼容模式");
            }
        }
    }

    public static void verify(Connection target) throws SQLException {
        verifyMode(target);
        try (Statement statement = target.createStatement();
             ResultSet result = statement.executeQuery(DATABASE_DEFAULT)) {
            if (!result.next()) {
                throw new SQLException("无法读取金仓目标数据库的编码和默认排序规则");
            }
            String encoding = result.getString(1);
            String collation = result.getString(2);
            if (!ENCODING.equals(encoding) || !COLLATION.equals(collation)) {
                throw new SQLException("金仓目标数据库须使用 " + ENCODING + " + " + COLLATION + "。"
                        + " 当前配置为 " + encoding + " + " + (collation == null ? result.getString(3) : collation)
                        + "。请连接符合要求的目标库，或对旧库显式设置 sync.kingbase.require-utf8-general-ci=false");
            }
        } catch (SQLException error) {
            if ("42703".equals(error.getSQLState())) {
                throw new SQLException("当前金仓版本无法核验数据库默认排序规则。请确认目标版本支持 CREATE DATABASE ... COLLATE",
                        error.getSQLState(), error);
            }
            throw error;
        }
    }
}
