package com.sync.mysql2pgsql.config;

import lombok.Data;
import lombok.Getter;
import lombok.Setter;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.stereotype.Component;

import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.StringJoiner;

@Data
@Component
@ConfigurationProperties(prefix = "sync")
public class SyncProperties {

    private SourceProperties source = new SourceProperties();
    private DataSourceProperties target = new DataSourceProperties();
    private Settings settings = new Settings();
    private Ignore ignore = new Ignore();
    private Kingbase kingbase = new Kingbase();
    private PostgreSQL postgresql = new PostgreSQL();

    public boolean usesPostgreSqlKdts() {
        return "mysql".equalsIgnoreCase(source.getType()) && "postgresql".equalsIgnoreCase(target.getType());
    }

    public boolean ignoresMySqlFulltextIndexes() {
        return "mysql".equalsIgnoreCase(source.getType()) && source.isIgnoreFulltextIndexes();
    }

    /** 源连接池和 KDTS 必须以相同方式读取 TINYINT(1)，避免整数状态被折叠为布尔值。 */
    public String sourceJdbcUrl() {
        boolean postgresql = usesPostgreSqlKdts();
        boolean kingbase = "mysql".equalsIgnoreCase(source.getType()) && "kingbase".equalsIgnoreCase(target.getType());
        if (!postgresql && !kingbase) {
            return source.getUrl();
        }
        String[] url = source.getUrl().split("\\?", 2);
        StringJoiner options = new StringJoiner("&", url[0] + "?", "");
        if (url.length == 2) {
            for (String option : url[1].split("&")) {
                String name = option.split("=", 2)[0];
                if (!name.isEmpty() && !"tinyInt1isBit".equalsIgnoreCase(name)
                        && !(postgresql && "yearIsDateType".equalsIgnoreCase(name))) {
                    options.add(option);
                }
            }
        }
        options.add("tinyInt1isBit=false");
        if (postgresql) {
            options.add("yearIsDateType=false");
        }
        return options.toString();
    }

    @Data
    public static class PostgreSQL {
        private Path kdtsHome = Path.of("./KDTS-CLI");
        private Duration kdtsTimeout = Duration.ofMinutes(30);
        private String metadataUrl = "jdbc:h2:file:./data/sync-meta-postgresql-kdts;AUTO_SERVER=TRUE";
    }

    @Data
    public static class Kingbase {
        private Path kdtsHome;
        private Duration kdtsTimeout = Duration.ofMinutes(30);
        private String metadataUrl = "jdbc:h2:file:./data/sync-meta-kingbase;AUTO_SERVER=TRUE";
        private boolean requireUtf8GeneralCi = true;
        private boolean autoCreateDatabase;
        private String maintenanceDatabase = "kingbase";
    }

    @Getter
    @Setter
    public static class SourceProperties extends DataSourceProperties {
        private boolean ignoreFulltextIndexes;
        private boolean kdtsSerialByDatabase;
    }

    @Data
    public static class DataSourceProperties {
        /**
         * 数据库类型
         * 源数据库支持: mysql, postgresql, oracle
         * 目标数据库支持: postgresql, oracle, kingbase
         */
        private String type;

        private String url;
        private String username;
        private String password;
        private String driverClassName;

        // HikariCP 连接池配置
        private HikariProperties hikari = new HikariProperties();
    }

    @Data
    public static class HikariProperties {
        private int maximumPoolSize = 10;           // 最大连接数
        private int minimumIdle = 5;                // 最小空闲连接
        private long connectionTimeout = 30000;     // 连接超时 30秒
        private long idleTimeout = 600000;          // 空闲超时 10分钟
        private long maxLifetime = 1800000;         // 最大生命周期 30分钟
        private long keepaliveTime = 60000;         // 保活时间 1分钟
        private int reservedConnections = 10;       // 预留连接数（为其他应用保留）
    }

    @Data
    public static class Settings {
        private int batchSize = 1000;
        private int fetchSize = 500;
        private int checkBatchSize = 100;

        /**
         * 无主键表的同步策略
         * true: 每次同步时 TRUNCATE 表并重新加载全部数据（推荐）
         * false: 跳过无主键表的增量同步
         */
        private boolean truncateNoPkTables = true;
    }

    @Data
    public static class Ignore {
        private List<String> databases = new ArrayList<>();
        private List<String> tables = new ArrayList<>();
        private List<String> tableData = new ArrayList<>();
    }
}
