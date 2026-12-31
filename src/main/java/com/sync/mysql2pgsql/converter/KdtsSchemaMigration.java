package com.sync.mysql2pgsql.converter;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.sync.mysql2pgsql.config.SyncProperties;
import com.sync.mysql2pgsql.model.TableMetadata;
import lombok.extern.slf4j.Slf4j;
import org.yaml.snakeyaml.LoaderOptions;
import org.yaml.snakeyaml.Yaml;
import org.yaml.snakeyaml.constructor.SafeConstructor;

import java.io.IOException;
import java.io.InputStream;
import java.io.Writer;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.SQLException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.jar.JarEntry;
import java.util.jar.JarFile;
import java.util.jar.JarOutputStream;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import java.util.stream.Stream;

@Slf4j
final class KdtsSchemaMigration {

    enum Target {
        KINGBASE("mysql", "mysql2kingbase", "kingbase"),
        POSTGRESQL("mysql_to_pg", "mysql2postgresql", "postgresql");

        private final String profile;
        private final String task;
        private final String driverDirectory;

        Target(String profile, String task, String driverDirectory) {
            this.profile = profile;
            this.task = task;
            this.driverDirectory = driverDirectory;
        }

        String datasourceFile() {
            return "datasource-" + profile + ".yml";
        }
    }

    private static final Pattern RESULT = Pattern.compile(
            "\\b([A-Z_]+) - success: (\\d+), failed: (\\d+), ignored: (\\d+), total: (\\d+)");

    static final class ConcurrentSchemaJobException extends SQLException {
        ConcurrentSchemaJobException(String message) {
            super(message);
        }
    }

    private final SyncProperties properties;
    private final Target targetType;

    KdtsSchemaMigration(SyncProperties properties, Target targetType) {
        this.properties = properties;
        this.targetType = targetType;
    }

    void provisionMissingTables(Connection source, Connection target, List<TableMetadata> missing,
                                String sourceVersion, String targetVersion) throws SQLException {
        if (properties.getSource().isKdtsSerialByDatabase()) {
            var groups = groupByDatabase(missing);
            if (groups.size() > 1) {
                // 金仓在 KDTS 阶段创建外键，不能将可能相互依赖的库分到不同的建表进程。
                if (targetType == Target.KINGBASE && MySQLSchemaSupport.hasCrossDatabaseForeignKeys(source, groups.keySet())) {
                    log.warn("源库存在跨库外键，KDTS 保持合并建表");
                } else {
                    log.info("KDTS 按源库串行建表，共 {} 个库", groups.size());
                    runByDatabase(source, groups, sourceVersion, targetVersion);
                    if (!MySQLSchemaSupport.findMissingTables(target, missing).isEmpty()) {
                        throw new SQLException("KDTS 串行建表结束后仍有缺表，已停止结构同步");
                    }
                    return;
                }
            }
        }
        try {
            run(missing, sourceVersion, targetVersion, MySQLSchemaSupport.needsVendorIndexes(source, missing));
        } catch (ConcurrentSchemaJobException firstFailure) {
            List<TableMetadata> remaining = MySQLSchemaSupport.findMissingTables(target, missing);
            if (remaining.isEmpty() || remaining.size() == missing.size()) {
                throw firstFailure;
            }
            // KDTS 并行迁移多个源库时可能留下部分已建表，按源库重试余下的表。
            log.warn("KDTS 建表部分完成，按源库重试剩余 {} 张表。{}", remaining.size(), firstFailure.getMessage());
            try {
                runByDatabase(source, groupByDatabase(remaining), sourceVersion, targetVersion);
                if (!MySQLSchemaSupport.findMissingTables(target, remaining).isEmpty()) {
                    throw new SQLException("KDTS 分库重试结束后仍有缺表，已停止结构同步");
                }
            } catch (SQLException retryFailure) {
                retryFailure.addSuppressed(firstFailure);
                throw retryFailure;
            }
        }
    }

    private static Map<String, List<TableMetadata>> groupByDatabase(List<TableMetadata> tables) {
        return tables.stream().collect(Collectors.groupingBy(
                TableMetadata::getSourceDatabase, LinkedHashMap::new, Collectors.toList()));
    }

    private void runByDatabase(Connection source, Map<String, List<TableMetadata>> groups,
                               String sourceVersion, String targetVersion) throws SQLException {
        for (List<TableMetadata> database : groups.values()) {
            run(database, sourceVersion, targetVersion, MySQLSchemaSupport.needsVendorIndexes(source, database));
        }
    }

    void run(List<TableMetadata> tables, String sourceVersion, String targetVersion, boolean migrateIndexes)
            throws SQLException {
        boolean kingbase = targetType == Target.KINGBASE;
        Path configuredHome = kingbase ? properties.getKingbase().getKdtsHome() : properties.getPostgresql().getKdtsHome();
        String configPath = "sync." + targetType.driverDirectory + ".kdts-";
        if (configuredHome == null) {
            throw new SQLException("请配置 " + configPath + "home 指向 KDTS-CLI 安装目录");
        }
        Path kdtsHome = configuredHome.toAbsolutePath().normalize();
        Path conf = kdtsHome.resolve("conf");
        Path lib = kdtsHome.resolve("lib");
        if (!Files.isRegularFile(conf.resolve(targetType.datasourceFile())) || !Files.isDirectory(lib)) {
            throw new SQLException("KDTS 安装目录缺少 conf/" + targetType.datasourceFile()
                    + " 或 lib/，请检查 " + configPath + "home：" + kdtsHome);
        }
        Duration timeout = kingbase ? properties.getKingbase().getKdtsTimeout()
                : properties.getPostgresql().getKdtsTimeout();
        if (timeout == null || timeout.isZero() || timeout.isNegative()) {
            throw new SQLException(configPath + "timeout 必须大于 0");
        }
        Map<String, String> schemas = new LinkedHashMap<>();
        for (TableMetadata table : tables) {
            schemas.put(table.getSourceDatabase(), table.getTargetSchema());
        }
        Path runDirectory = null;
        Path datasource = null;
        Process process = null;
        try {
            runDirectory = Files.createTempDirectory(targetType.task + "-kdts-");
            Path runConf = Files.createDirectory(runDirectory.resolve("conf"));
            datasource = runConf.resolve(targetType.datasourceFile());
            copyResources(conf, runConf, List.of("mapping_rule", "exclude_reserved_word", "reserved_word", "search_path",
                    "logback.xml", "kdts.crt", "kdts.keystore"));
            configureTypeOverrides(runConf);
            copyResources(kdtsHome.resolve("drivers"), runDirectory.resolve("drivers"),
                    List.of("mysql", targetType.driverDirectory, "junixsocket"));
            configure(conf, runConf, schemas, tables, sourceVersion, targetVersion, migrateIndexes);
            Path logs = Files.createDirectory(runDirectory.resolve("logs"));
            Path output = runDirectory.resolve("kdts.log");
            List<String> command = command(lib, runConf, logs);
            process = new ProcessBuilder(command)
                    .directory(runDirectory.toFile())
                    .redirectErrorStream(true)
                    .redirectOutput(output.toFile())
                    .start();
            log.info("KDTS 开始建表，数据库数 {}，表数 {}，诊断目录 {}", schemas.size(), tables.size(), runDirectory);
            if (!process.waitFor(timeout.toMillis(), TimeUnit.MILLISECONDS)) {
                throw new SQLException("KDTS 建表超时，诊断目录 " + runDirectory);
            }
            verifyResult(output, tables.size(), process.exitValue());
            log.info("KDTS 建表进程结束，诊断目录 {}", runDirectory);
        } catch (IOException e) {
            throw new SQLException("无法启动 KDTS，请检查安装目录及临时目录访问权限 " + kdtsHome, e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new SQLException("KDTS 建表被中断，诊断目录 " + runDirectory, e);
        } finally {
            if (process != null && process.isAlive()) {
                process.destroyForcibly();
            }
            if (datasource != null) {
                try {
                    Files.deleteIfExists(datasource);
                } catch (IOException e) {
                    log.error("无法删除 KDTS 临时连接配置，请检查 {}", datasource);
                }
            }
        }
    }

    void verifyResult(Path output, int expectedTables, int exitCode) throws IOException, SQLException {
        int createdTables = 0;
        int failures = 0;
        boolean concurrentSchemaJobFailure = false;
        try (var reader = Files.newBufferedReader(output, StandardCharsets.UTF_8)) {
            String line;
            while ((line = reader.readLine()) != null) {
                concurrentSchemaJobFailure |= line.equals("java.util.ConcurrentModificationException")
                        || line.startsWith("java.util.ConcurrentModificationException:");
                Matcher result = RESULT.matcher(line);
                if (result.find()) {
                    failures += Integer.parseInt(result.group(3));
                    if ("TABLE".equals(result.group(1))) {
                        createdTables += Integer.parseInt(result.group(2));
                    }
                }
            }
        }
        if (exitCode != 0 || failures != 0 || createdTables != expectedTables) {
            String reason = "KDTS 建表报告未通过，退出码 " + exitCode + "，已建 " + createdTables + "/" + expectedTables
                    + " 张表，失败对象 " + failures + " 个，诊断目录 " + output.getParent();
            if (exitCode == 0 && concurrentSchemaJobFailure
                    && failures == 0 && createdTables > 0 && createdTables < expectedTables) {
                throw new ConcurrentSchemaJobException(reason);
            }
            throw new SQLException(reason);
        }
    }

    private void configure(Path conf, Path runConf, Map<String, String> schemas, List<TableMetadata> tables,
                           String sourceVersion, String targetVersion, boolean migrateIndexes)
            throws IOException {
        Map<String, Object> application = readYaml(conf.resolve("application.yml"));
        application.put("active", targetType.profile);
        application.put("runningMode", "DataMigration");
        writeYaml(runConf.resolve("application.yml"), application);

        String datasourceFile = targetType.datasourceFile();
        Map<String, Object> configuration = readYaml(conf.resolve(datasourceFile));
        if (!(configuration.get("sources") instanceof List<?> definitions) || definitions.isEmpty()) {
            throw new IOException("KDTS " + datasourceFile + " 缺少 sources");
        }
        Map<String, Object> source = asMap(definitions.getFirst());
        Map<String, Object> target = asMap(configuration.get("target"));
        // 统一使用 sourceJdbcUrl()，确保 MySQL 源的 JDBC 参数正确（tinyInt1isBit=false）
        String sourceUrl = properties.sourceJdbcUrl();
        if (migrateIndexes && properties.ignoresMySqlFulltextIndexes()) {
            stageFulltextFilter(runConf.resolveSibling("drivers").resolve("mysql"), sourceVersion);
            sourceUrl = sourceUrlWithFulltextFilter(sourceUrl);
        }
        connection(source, properties.getSource(), sourceUrl);
        connection(target, properties.getTarget(), properties.getTarget().getUrl());

        source.put("schemas", String.join(",", schemas.keySet()));
        source.put("schemaExcludes", null);
        source.put("tableIncludes", tables.stream()
                .map(table -> table.getSourceDatabase() + "." + table.getSourceTable())
                .collect(Collectors.joining(",")));
        source.put("tableExcludes", null);
        source.put("dbVersion", sourceVersion);
        source.put("defaultReadOnly", true);
        source.put("migrateTableStructure", true);
        source.put("migrateTableData", false);
        for (String object : List.of("TablePrimaryKey", "TableUnique", "TableCheck")) {
            source.put("migrate" + object, true);
        }
        // PostgreSQL 路径根据源表的实际大小写恢复外键。
        source.put("migrateTableForeignKey", targetType == Target.KINGBASE);
        source.put("migrateTableIndex", migrateIndexes);
        for (String object : List.of("View", "Function", "Procedure", "Trigger", "Comment")) {
            source.put("migrate" + object, false);
        }
        source.put("useManualScript", false);
        source.put("useDms", false);

        target.put("schemas", String.join(",", schemas.values()));
        // 清空 KDTS 安装配置里的前后缀，保持目标模式和源库同名。
        target.put("schemaPrefix", null);
        target.put("schemaSuffix", null);
        target.put("dbVersion", targetVersion);
        if (targetType == Target.KINGBASE) {
            // 这里选择 KDTS 输出语法，目标实例使用 MySQL 兼容模式。
            target.put("compatibleDbType", "PG");
            target.put("useCollate", false);
        }
        target.put("createTargetSchema", true);
        target.put("dropExistingObject", false);
        target.put("truncateTable", false);
        target.put("deleteWriteJobData", false);
        target.put("issueCheckpoint", false);
        target.put("logSuccessScript", true);
        target.put("excludeReservedWords", false);

        configuration.put("sources", List.of(source));
        configuration.put("target", target);
        writeYaml(runConf.resolve(datasourceFile), configuration);
    }

    private void configureTypeOverrides(Path conf) throws IOException {
        boolean kingbase = targetType == Target.KINGBASE;
        Path mapping = conf.resolve("mapping_rule/data_type/" + (kingbase ? "mysql_to_kingbase_pg.json" : "mysql_to_pg.json"));
        ObjectMapper mapper = new ObjectMapper();
        JsonNode rules = mapper.readTree(mapping.toFile());
        for (JsonNode rule : rules) {
            JsonNode source = rule.path("sourceType");
            String sourceType = source.path("name").asText();
            if ("JSON".equals(sourceType)) {
                ((ObjectNode) rule.get("targetType")).put("name", "json");
            } else if (kingbase && "BIGINT UNSIGNED".equals(sourceType) && !source.path("autoIncrement").asBoolean()) {
                ((ObjectNode) rule.get("targetType")).put("name", "bigint unsigned");
            } else if (kingbase && "DATETIME".equals(sourceType)) {
                // KDTS 读取的长度是 JDBC 显示宽度。小数秒精度取 SCALE，未指定时按 MySQL 默认值 0 处理。
                ((ObjectNode) source).remove(List.of("lengthMin", "lengthMax"));
                ObjectNode target = (ObjectNode) rule.get("targetType");
                target.remove(List.of("lengthMin", "lengthMax"));
                target.put("name", "DATETIME");
                ObjectNode mappingRule = (ObjectNode) rule;
                mappingRule.put("regexMatchReplace", true);
                mappingRule.putArray("regularExpressions").add("(?i)^DATETIME\\([0-9]+\\)$")
                        .add("(?i)^DATETIME$");
                mappingRule.putArray("regularReplacements").add("DATETIME(${SCALE})").add("DATETIME(0)");
            }
        }
        mapper.writeValue(mapping.toFile(), rules);
    }

    private static void connection(Map<String, Object> config, SyncProperties.DataSourceProperties properties, String url) {
        config.put("url", url);
        config.put("username", properties.getUsername());
        config.put("password", properties.getPassword());
    }

    private static String sourceUrlWithFulltextFilter(String url) {
        String[] parts = url.split("\\?", 2);
        List<String> options = new ArrayList<>();
        String interceptors = "";
        if (parts.length == 2) {
            for (String option : parts[1].split("&")) {
                String[] parameter = option.split("=", 2);
                String name = URLDecoder.decode(parameter[0], StandardCharsets.UTF_8);
                if ("queryInterceptors".equalsIgnoreCase(name)) {
                    interceptors = parameter.length == 2 ? parameter[1] : "";
                } else if (!name.isEmpty() && !"useInformationSchema".equalsIgnoreCase(name)) {
                    options.add(option);
                }
            }
        }
        // Connector/J's getIndexInfo must use SHOW INDEX so the result includes the native index type.
        options.add("useInformationSchema=false");
        String filter = MySQLFulltextIndexInterceptor.class.getName();
        options.add("queryInterceptors=" + (interceptors.isEmpty() ? filter : interceptors + "%2C" + filter));
        return parts[0] + "?" + String.join("&", options);
    }

    private static void stageFulltextFilter(Path drivers, String sourceVersion) throws IOException {
        // KDTS 优先加载版本子目录中的 JDBC JAR，目录为空时从上一级加载。
        Path directory = drivers.resolve(sourceVersion);
        List<Path> jars = driverJars(directory);
        if (jars.isEmpty()) {
            directory = drivers;
            jars = driverJars(directory);
        }
        boolean supportsFilter = false;
        for (Path path : jars) {
            try (JarFile jar = new JarFile(path.toFile())) {
                if (jar.getJarEntry("com/mysql/cj/interceptors/QueryInterceptor.class") != null) {
                    supportsFilter = true;
                    break;
                }
            }
        }
        if (!supportsFilter) {
            throw new IOException("过滤 MySQL FULLTEXT 索引需要 KDTS 使用项目配套的 MySQL Connector/J 8 驱动");
        }

        String entry = MySQLFulltextIndexInterceptor.class.getName().replace('.', '/') + ".class";
        try (InputStream bytes = KdtsSchemaMigration.class.getResourceAsStream("/" + entry)) {
            if (bytes == null) {
                throw new IOException("缺少 KDTS 的 MySQL FULLTEXT 过滤类");
            }
            Path filter = directory.resolve("mysql-fulltext-filter.jar");
            try (JarOutputStream jar = new JarOutputStream(Files.newOutputStream(filter))) {
                jar.putNextEntry(new JarEntry(entry));
                bytes.transferTo(jar);
                jar.closeEntry();
            }
        }
    }

    private static List<Path> driverJars(Path directory) throws IOException {
        if (!Files.isDirectory(directory)) {
            return List.of();
        }
        try (Stream<Path> files = Files.list(directory)) {
            return files.filter(Files::isRegularFile).filter(path -> path.getFileName().toString().endsWith(".jar")).toList();
        }
    }

    private static Map<String, Object> readYaml(Path path) throws IOException {
        try (InputStream input = Files.newInputStream(path)) {
            return asMap(new Yaml(new SafeConstructor(new LoaderOptions())).load(input));
        }
    }

    private static Map<String, Object> asMap(Object value) throws IOException {
        if (!(value instanceof Map<?, ?> entries)) {
            throw new IOException("KDTS YAML 配置格式无效");
        }
        Map<String, Object> result = new LinkedHashMap<>();
        for (Map.Entry<?, ?> entry : entries.entrySet()) {
            if (!(entry.getKey() instanceof String key)) {
                throw new IOException("KDTS YAML 配置键必须为字符串");
            }
            result.put(key, entry.getValue());
        }
        return result;
    }

    private static void writeYaml(Path path, Map<String, Object> value) throws IOException {
        try (Writer writer = Files.newBufferedWriter(path, StandardCharsets.UTF_8)) {
            new Yaml().dump(value, writer);
        }
    }

    private static void copyResources(Path source, Path target, List<String> names) throws IOException {
        for (String name : names) {
            Path root = source.resolve(name);
            if (!Files.exists(root)) {
                continue;
            }
            try (Stream<Path> paths = Files.walk(root)) {
                for (Path path : paths.toList()) {
                    Path destination = target.resolve(source.relativize(path));
                    if (Files.isDirectory(path)) {
                        Files.createDirectories(destination);
                    } else {
                        Files.createDirectories(destination.getParent());
                        Files.copy(path, destination);
                    }
                }
            }
        }
    }

    private List<String> command(Path lib, Path conf, Path logs) throws IOException {
        List<String> jars;
        try (Stream<Path> files = Files.list(lib)) {
            jars = files.filter(path -> path.getFileName().toString().endsWith(".jar"))
                    .filter(path -> !path.getFileName().toString().startsWith("slf4j-api-2.0.0-alpha"))
                    .sorted(Comparator.comparing(path -> path.getFileName().toString().startsWith("slf4j-api-") ? 0 : 1))
                    .map(Path::toString)
                    .toList();
        }
        if (jars.stream().map(Path::of).noneMatch(path -> path.getFileName().toString().startsWith("kdts-app-"))) {
            throw new IOException("KDTS lib 中缺少 kdts-app");
        }
        String javaExecutable = System.getProperty("os.name").startsWith("Windows") ? "java.exe" : "java";
        List<String> command = new ArrayList<>(List.of(Path.of(System.getProperty("java.home"), "bin", javaExecutable).toString(),
                "-Xms128m", "-Xmx1200m", "-Dfile.encoding=UTF-8", "-Duser.language=en", "-Duser.country=US",
                "-Djava.awt.headless=true", "-Dcache_enable=true",
                "-Djavax.xml.parsers.SAXParserFactory=com.sun.org.apache.xerces.internal.jaxp.SAXParserFactoryImpl",
                "-Dconfig.path=" + conf, "-Dloader.path=" + lib, "-Dlog.path=" + logs,
                "-Dlogback.configurationFile=" + conf.resolve("logback.xml"), "-Dtask.name=" + targetType.task,
                "--add-opens=java.base/jdk.internal.loader=ALL-UNNAMED", "--add-opens=jdk.zipfs/jdk.nio.zipfs=ALL-UNNAMED",
                "--add-opens=java.base/java.net=ALL-UNNAMED", "--add-opens=java.base/java.lang.invoke=ALL-UNNAMED",
                "-cp", String.join(java.io.File.pathSeparator, jars), "com.kingbase.kdts.DataMigrationApplication"));
        return command;
    }
}
