# db-migrator · 数据库迁移与同步工具

基于 Spring Boot 3 和 JDK 21。当前支持将 MySQL 的业务库迁移到 PostgreSQL 或 KingbaseES V9（MySQL 兼容模式）。每个 MySQL 库映射为目标数据库中的同名 schema，支持建表、全量同步、增量同步和数据核对。

## 特性

- ✅ **DDL 自动同步**：自动检测主键，转换数据类型，保留字段注释
- ✅ **全量数据同步**：首次运行时批量导入所有数据
- ✅ **增量同步**：按主键增量写入或扫描，核对后补写缺行和更新差异
- ✅ **数据核对**：逐行逐字段对比，自动修复原地修改的数据
- ✅ **并行处理**：按连接池容量并发同步和核对表数据
- ✅ **一键启动**：自动判断全量/增量模式，同步和核对自动执行
- ✅ **忽略配置**：支持忽略指定数据库和表
- ✅ **元数据管理**：使用 H2 嵌入式数据库记录同步进度

## 技术栈

- **JDK 21** - Java 运行环境
- **Spring Boot 3.2.1** - 应用框架
- **H2 Database** - 嵌入式元数据存储
- **MySQL Connector/J** - MySQL 驱动
- **PostgreSQL JDBC Driver** - PostgreSQL 驱动
- **KingbaseES JDBC Driver** - 金仓驱动，随应用 JAR 打包

## 迁移准备

以下命令在项目根目录用 Bash 执行。准备 JDK 21、Maven、可访问的 MySQL 源实例，以及一个已创建的目标数据库。建议首次迁移使用空目标库。源用户需要能看到要迁移的库表并读取数据和元数据，目标用户需要能创建 schema 和对象、写入表及调整序列。

如果 `java -version` 或 `mvn -version` 显示其他 Java 版本，将 `JAVA_HOME` 指向 JDK 21，并将 `$JAVA_HOME/bin` 放到 `PATH` 前面。

本机首次安装 KDTS 并构建应用时执行以下命令。

```bash
java -version
mvn -version
tar -xf src/main/resources/kdts/KDTS-CLI-1.0.5.337.tar.xz
mvn package -DskipTests
```

在项目根目录启动时，Windows 和 WSL 都会使用 `./KDTS-CLI`，可以跳过已有目录的解压步骤。安装在其他位置时，修改所用配置文件中的 `sync.postgresql.kdts-home` 或 `sync.kingbase.kdts-home`，也可以临时设置 `KDTS_HOME` 覆盖默认路径。安装目录应包含 `conf/`、`lib/` 和 `drivers/`。

安装包取自金仓 V009R001C001B0030 安装介质，包含 KDTS CLI 1.0.5.337 和两条迁移路径所需驱动。应用通过自身使用的 JDK 启动 KDTS。

### 配置文件怎么改

本项目只有一个应用 JAR。每次运行选择一个目标，加载对应的配置文件并启动一次应用。应用在迁移表结构时会自动运行 KDTS。

选择下面的一种目标，复制对应的完整示例到项目根目录的 `migration-2pg.yml` 或 `migration-2kb.yml`。启动命令通过 `--spring.config.additional-location` 载入该文件，覆盖项目自带的 `src/main/resources/application.yml`。修改外部 YAML 后重启服务即可生效。

如果直接修改 `src/main/resources/application.yml`，将所选示例的 `server` 和 `sync` 配置合并到文件中的同名节点，每个节点只写一次。保留原文件的 `spring.sql.init` 等应用配置。随后重新运行 `mvn package -DskipTests`，启动时直接执行 `java -jar target/db-migrator-1.0.0.jar`。

两条路径共用以下源端配置。把主机、端口、用户名和时区换成实际值，在启动 Java 的同一个终端中执行。

```bash
export MYSQL_JDBC_URL='jdbc:mysql://mysql.example.internal:3306/?serverTimezone=Asia/Shanghai'
export MYSQL_USERNAME='migration_reader'
read -r -s -p 'MySQL password: ' MYSQL_PASSWORD
printf '\n'
export MYSQL_PASSWORD
```

源 JDBC URL 示例省略了默认库名。应用按源账号可见的库枚举表，再应用 `sync.ignore`。即使 URL 带了默认库名，迁移范围仍由枚举结果和忽略规则决定。目标 JDBC URL 的路径填写已经创建好的**目标数据库名**，源库名会在该数据库内创建为同名 schema。

## MySQL → PostgreSQL（2pg）

### 1. 配置 PostgreSQL 目标

使用原生 PostgreSQL 12 或以上版本。选择将在其中创建业务 schema 的数据库，例如 `postgres`。创建 `migration-2pg.yml`。

```yaml
server:
  address: 127.0.0.1
  port: 58321

sync:
  source:
    type: mysql
    ignore-fulltext-indexes: false
    url: "${MYSQL_JDBC_URL}"
    username: "${MYSQL_USERNAME}"
    password: "${MYSQL_PASSWORD}"
    driver-class-name: com.mysql.cj.jdbc.Driver
  target:
    type: postgresql
    url: "${POSTGRESQL_JDBC_URL}"
    username: "${POSTGRESQL_USERNAME}"
    password: "${POSTGRESQL_PASSWORD}"
    driver-class-name: org.postgresql.Driver
  postgresql:
    kdts-home: "${KDTS_HOME:./KDTS-CLI}"
    kdts-timeout: 30m
    metadata-url: "jdbc:h2:file:./data/sync-meta-postgresql-kdts;AUTO_SERVER=TRUE"
  ignore:
    databases: [information_schema, mysql, performance_schema, sys]
    tables:
      - "%.temp_%"
    table-data: []
  auto-incremental:
    enabled: false
```

### 2. 使用 PostgreSQL 配置启动应用

```bash
export POSTGRESQL_JDBC_URL='jdbc:postgresql://postgres.example.internal:5432/postgres'
export POSTGRESQL_USERNAME='migration_writer'
read -r -s -p 'PostgreSQL password: ' POSTGRESQL_PASSWORD
printf '\n'
export POSTGRESQL_PASSWORD
java -jar target/db-migrator-1.0.0.jar --spring.config.additional-location=file:./migration-2pg.yml
```

启动日志应显示 `MySQL → PostgreSQL (KDTS)`。当源库和目标库类型分别为 `mysql` 和 `postgresql` 时，表结构由 KDTS 迁移。安装目录默认为启动目录下的 `./KDTS-CLI`，可以用 `sync.postgresql.kdts-home` 指定其他路径。

### 3. 运行 2pg 迁移

```bash
curl -fsS http://127.0.0.1:58321/api/sync/health
curl -fsS -X POST http://127.0.0.1:58321/api/sync/start
curl -fsS http://127.0.0.1:58321/api/sync/status
```

KDTS 创建缺少的表。应用检查已有列类型和主键，并恢复支持的外键、索引、注释、生成列和 `ON UPDATE CURRENT_TIMESTAMP`。重复查询 `/status`，按下文的验收步骤确认完成。生成列支持已验证的整数算术和简单文本 `CASE WHEN`，`VIRTUAL` 生成列需要 PostgreSQL 18。

## MySQL → KingbaseES V9（2金仓）

### 1. 确认金仓模式并配置目标

目标金仓必须使用 MySQL 兼容模式。默认启用严格检查，目标库的编码和默认排序规则须为 `UTF8` 和 `utf8_general_ci`。可在已有目标库中核查。

```sql
SELECT version();
SHOW database_mode;
SELECT pg_catalog.pg_encoding_to_char(encoding), daticulocale, datcollate
FROM pg_catalog.pg_database WHERE datname = pg_catalog.current_database();
```

| `sync.kingbase` 配置 | 默认值 | 行为 |
| --- | --- | --- |
| `require-utf8-general-ci` | `true` | 启动和同步时检查编码与排序规则。沿用 `SQL_ASCII` 或无法读取 `daticulocale` 的旧库时可设为 `false`。两种设置下，全量和增量同步都要求金仓采用 MySQL 兼容模式。 |
| `auto-create-database` | `false` | 仅严格模式下有效。设为 `true` 后，若目标库不存在且 H2 中没有目标绑定和表进度，启动时会通过同实例的维护库创建目标库。 |
| `maintenance-database` | `kingbase` | 自动建库使用的维护库。迁移账号需要能连接该库并有 `CREATEDB` 权限。 |

已有库不会被自动重建或更改数据库级排序规则。若目标库不存在，但 H2 保留着旧的目标绑定或表进度，工具会在建库前停止并保留这些记录。请先检查目标地址。确认要迁入新库时，即使新旧库同名，也要把 `sync.kingbase.metadata-url` 指向新的 H2 文件，再启动服务并执行全量同步。

创建 `migration-2kb.yml`。选择 `sync.target.type: kingbase`，按示例使用项目根目录的 KDTS。

```yaml
server:
  address: 127.0.0.1
  port: 58139

sync:
  source:
    type: mysql
    ignore-fulltext-indexes: false
    url: "${MYSQL_JDBC_URL}"
    username: "${MYSQL_USERNAME}"
    password: "${MYSQL_PASSWORD}"
    driver-class-name: com.mysql.cj.jdbc.Driver
  target:
    type: kingbase
    url: "${KINGBASE_JDBC_URL}"
    username: "${KINGBASE_USERNAME}"
    password: "${KINGBASE_PASSWORD}"
    driver-class-name: com.kingbase8.Driver
  kingbase:
    kdts-home: "${KDTS_HOME:./KDTS-CLI}"
    kdts-timeout: 30m
    metadata-url: "jdbc:h2:file:./data/sync-meta-kingbase;AUTO_SERVER=TRUE"
    require-utf8-general-ci: true
    auto-create-database: false
    maintenance-database: kingbase
  ignore:
    databases: [information_schema, mysql, performance_schema, sys]
    tables:
      - "%.temp_%"
    table-data: []
  auto-incremental:
    enabled: false
```

### 2. 使用金仓配置启动应用

```bash
export KINGBASE_JDBC_URL='jdbc:kingbase8://kingbase.example.internal:54321/kingbase'
export KINGBASE_USERNAME='migration_writer'
read -r -s -p 'KingbaseES password: ' KINGBASE_PASSWORD
printf '\n'
export KINGBASE_PASSWORD
java -jar target/db-migrator-1.0.0.jar --spring.config.additional-location=file:./migration-2kb.yml
```

启动日志应显示 `MySQL → KingbaseES`。金仓目标使用 `jdbc:kingbase8://` 和 `com.kingbase8.Driver`。应用使用打包在 JAR 内的金仓驱动同步和核对数据，KDTS 使用安装目录里的金仓驱动创建表结构。目标 URL 中的 `kingbase` 是数据库名，按实际环境替换。

### 3. 运行 2金仓迁移

```bash
curl -fsS http://127.0.0.1:58139/api/sync/health
curl -fsS -X POST http://127.0.0.1:58139/api/sync/start
curl -fsS http://127.0.0.1:58139/api/sync/status
```

KDTS 建表并迁移约束和索引。应用补建缺失的普通 B-tree 索引，迁移表、列和索引注释。目标编码为 `SQL_ASCII` 时，应用按 UTF-8 所需的字节数扩充受限长度的字符串列。重复查询 `/status`，按下文的验收步骤确认完成。 [金仓迁移工具手册](https://help.kingbase.com.cn/v9.4.12/development/application-develop-guide/tools/migrate_tools.html)

金仓只会为本轮新建、完全缺少主键的表尝试恢复主键。程序先确认源端是列顺序一致、没有前缀的普通升序 B-tree 主键，再在事务中锁表，复查目标仍无主键且没有数据。补建后重新校验主键和外键。已有表、非空表或主键定义冲突时会停止。

### 4. 检查金仓列类型和排序规则

- 源连接池和 KDTS 统一按整数读取 MySQL `TINYINT(1)`，保留真正的 `BIT(1)`。全量和增量写入前都会检查目标整数列能否容纳源值。如果旧列误建为 `BIT` 或 `BOOLEAN`，应先确认业务定义，再改型并按主键从 MySQL 恢复原值。`reset` 只清理迁移元数据。
- 金仓 `BIT` 参数以 `0x` 开头的十六进制文本写入。核对时按位值比较，忽略前导零，兼容 `0x` 和 `0X` 前缀。
- 新表中的 `DATETIME(p)` 保留小数秒精度，未指定精度时使用 `DATETIME(0)`。历史表中误建的 `TIMESTAMP` 列需要单独核对和改型。
- 对于显式声明的 `FLOAT(M,D)` 和 `DOUBLE(M,D)`，全量结构同步会补齐精度和范围约束。改型前会锁表检查已有值，转换会改变历史值时停止。增量同步只检查，发现精度或约束缺失时会在写入前报出具体列。
- 如果旧版范围约束可能放行舍入后越界的值（例如 `FLOAT(10,2)` 的 `100000000`），增量会提示先执行全量结构同步。全量会保留旧约束并添加 `chk_mysql_float_v2_` 开头的新约束。若已有数据越界，事务会回滚，请先核对源值和目标值。
- 严格模式下，普通新文本列继承目标库默认排序规则。对 MySQL 使用 `_bin` 的列，全量阶段会在事务中改用金仓 `utf8_bin`，增量阶段发现不匹配会在写入前停止。
- 两种模式都会在全量建表后和增量写入前报告列排序规则差异。继承默认排序规则的目标列按数据库实际规则比较，优先读取 `daticulocale`，旧库回退到 `datcollate`。一般差异只告警，保持同步。将 `logging.level.com.sync.mysql2pgsql.converter.KingbaseColumnCollations` 设为 `DEBUG` 可查看完整列清单。请使用业务查询复核大小写、重音、尾随空格和唯一性约束。

## 两条路径的验收、重跑和增量

KDTS 正常退出也会核对建表数量。仅当日志明确记录 `ConcurrentModificationException`、退出码为零、对象失败数为零、报告和实际清单都显示部分建表成功时，程序才按源库对缺表重试一次。复查仍缺表或出现其他错误时停止。

若 KDTS 在多库并发启动时出现此异常，可设置 `sync.source.kdts-serial-by-database=true`，从首次建表就按源库依次启动 KDTS。该选项默认关闭。串行模式会增加进程启动耗时，数据写入和核对仍按连接池容量并发执行。金仓依靠 KDTS 创建外键，发现源库存在跨库外键时仍合并建表并记录告警。

### 确认迁移完成

1. 首次在新的 H2 元数据库上调用 `POST /api/sync/start`，会按顺序执行建表、全量同步和数据核对。
2. 重复查询 `GET /api/sync/status`，等待 `status` 为 `COMPLETED`，并核对 `progress.completedTables` 和 `progress.totalTables`。健康检查的 `UP` 只表示 Java 服务可访问。若状态为 `FAILED`，查看 `errorMessage` 和应用日志中的首条异常。KDTS 日志和迁移报告的目录也会出现在应用日志中。
3. 在目标数据库中核对同名 schema 和表清单。对照 MySQL 和目标库逐表核对行数。对于关键表再核对主键和值、约束及索引。目标有额外数据时，行数差异需要结合保留的目标记录判断。
4. 同步会写入原始自增 ID，并在全量完成、数据核对补写后和自动增量轮次结束时校正目标序列。要验证省略 ID 时的实际生成值，可以先迁移到隔离的验证库，再选一张已迁移的自增表试插，核对生成的 ID 是否大于迁入的最大值。

例如，核对 `business_db.orders` 时，在两端分别执行。

```sql
-- MySQL
SELECT COUNT(*) FROM `business_db`.`orders`;

-- PostgreSQL 或 KingbaseES
SELECT COUNT(*) FROM "business_db"."orders";
```

### 重做全量同步

以下示例将端口设为 2pg 的 `58321`。操作 2金仓时，将 `SYNC_PORT` 改为 `58139`。如果修改过 `server.port`，使用实际值。

```bash
SYNC_PORT=58321
SYNC_URL="http://127.0.0.1:${SYNC_PORT}/api/sync"
curl -fsS "${SYNC_URL}/status"
curl -fsS "${SYNC_URL}/auto-incremental/status"
```

若自动增量正在运行，先调用 `POST /api/sync/auto-incremental/stop` 并等待当前轮次退出。确认没有运行中的任务后，按以下顺序执行。

```bash
curl -fsS -X POST "${SYNC_URL}/reset" &&
  curl -fsS -X POST "${SYNC_URL}/start"
curl -fsS "${SYNC_URL}/status"
```

`reset` 只清空本实例的 H2 同步记录。下一次 `start` 仍会复用兼容的目标表，检查结构并补建缺少的表。有主键的表按源主键写入，无主键表在全量阶段会清空目标表后重新装载。需要从完全干净的目标开始时，请使用新的空目标数据库和独立的 H2 文件。

### 继续增量同步

全量成功后，使用同一目标和同一 H2 元数据库，再调用一次 `POST /api/sync/start` 即可手动增量同步。也可以在同一个 `SYNC_URL` 上管理自动增量。

```bash
curl -fsS -X POST "${SYNC_URL}/auto-incremental/start"
curl -fsS "${SYNC_URL}/auto-incremental/status"
curl -fsS -X POST "${SYNC_URL}/auto-incremental/stop"
```

上面三条命令分别用于启动、查询和停止，按需单独执行。要让手动同步成功后自动启动循环，把 `sync.auto-incremental.enabled` 改为 `true`。可用 `interval-seconds`、`initial-delay-seconds` 和 `enable-data-check` 设置轮询间隔、首次全量成功后自动启动的等待时间及每轮是否核对。需要停止前台 Java 服务时，等当前任务结束后在运行 `java -jar` 的终端按 `Ctrl+C`。

## API 接口

### POST /api/sync/start

启动同步任务（自动判断全量/增量模式）

**响应示例：**
```json
{
  "success": true,
  "message": "同步任务已启动，请通过 /api/sync/status 查询进度"
}
```

### GET /api/sync/status

查询当前同步状态和进度

**响应示例：**
```json
{
  "taskId": "SYNC-a1b2c3d4",
  "status": "RUNNING",
  "currentPhase": "DATA_CHECK",
  "progress": {
    "totalTables": 10,
    "completedTables": 7,
    "currentTable": "user_orders"
  },
  "statistics": {
    "incrementalInserted": 100,
    "incrementalUpdated": 50,
    "checkDiffsFound": 5,
    "checkDiffsFixed": 5
  },
  "startTime": "2024-01-01T10:00:00",
  "endTime": null
}
```

**状态说明：**
- `IDLE` - 空闲
- `RUNNING` - 运行中
- `COMPLETED` - 完成
- `FAILED` - 失败

**阶段说明：**
- `DDL_SYNC` - DDL 同步（首次运行）
- `FULL_SYNC` - 全量同步（首次运行）
- `INCREMENTAL_SYNC` - 增量同步
- `DATA_CHECK` - 数据核对

核对进行中，`totalTables` 仅统计参与逐行核对的有主键表，`completedTables` 按核对成功的表递增。`currentTable` 显示一张正在核对的表，当前没有活动表时为空。逐表进度在内存中刷新，阶段切换时保存到 H2。任务成功结束后，两个计数恢复为本次参与数据同步的表数，包含无主键表。

### GET /api/sync/health

返回 Java 服务的健康状态。

### POST /api/sync/reset

清空当前实例的 H2 同步记录，使下一次 `start` 重新执行全量流程。操作要求当前手动任务和自动增量轮次均已退出。

## 工作原理

### 首次运行流程

```
1. DDL 同步
   ├─ 读取 MySQL 所有数据库和表结构
   ├─ 自动检测主键
   ├─ 使用对应的 KDTS 转换路径
   └─ 在目标数据库创建同名 schema 和表

2. 全量数据同步
   ├─ 按并发上限分配每张表的同步任务
   ├─ 批量读取源数据
   ├─ 批量插入目标库
   └─ 记录最大 ID 到元数据

3. 数据核对
   ├─ 按并发上限分配每张表的核对任务
   ├─ 按主键排序逐行对比
   ├─ 发现差异时自动修复
   └─ 记录差异日志
```

### 增量运行流程

```
1. 增量数据同步
   ├─ 可用整数主键水位的表，按 last_sync_id 增量读取后 UPSERT
   ├─ 复合主键等其他有主键的表，按完整主键扫描后 UPSERT
   └─ 无主键表，根据 truncate-no-pk-tables 重载或跳过

2. 数据核对
   ├─ 逐行逐字段对比源和目标
   ├─ 发现原地修改的数据
   ├─ 自动修复（以源库为准）
   └─ 记录差异日志
```

### 类型与结构差异

- 两条路径均将 MySQL `JSON` 映射为 `json`，将文本在第一个 NUL（`0x00`）处截断，并保留二进制字段的原始字节。以 NUL 开头的文本写为空字符串，SQL `NULL` 保留为 `NULL`。
- PostgreSQL 中非自增的 `BIGINT UNSIGNED` 映射为 `numeric`，自增列走 `bigserial`，上限为有符号 `bigint`。金仓使用 `BIGINT UNSIGNED`。金仓首次建表时，如果源自增计数器超过 `Long.MAX_VALUE`，仍会受到当前 KDTS 的限制。
- 默认将 MySQL `FULLTEXT` 映射为 GIN 全文索引，分词和查询语法遵循目标库。可通过 `sync.source.ignore-fulltext-indexes` 跳过。
- 源端字符排序规则、视图、存储过程、函数、源端触发器和源端删除需要单独处理。
- 金仓在空表上将受支持的 MySQL `VIRTUAL` 或 `STORED` 生成列恢复为 `STORED`，生成值会占用存储空间。支持已验证的整数算术、简单文本和整数常量 `CASE WHEN`，例如 `CASE WHEN deleted = 0 THEN 1 ELSE NULL END`。无法安全保留表达式或依赖的唯一约束时停止。原生 `ON UPDATE` 遵循金仓行为，值未变化的 `UPDATE` 也可能触发。

## 元数据管理

每套源、目标连接各使用独立的 H2 文件，同一套连接重启后继续使用原文件。示例 URL 对应的文件位于启动目录下。

关闭服务时会停止调度，通知手动任务中断，并为保存终态最多等待 10 秒。强杀进程或 H2 已关闭时，终态可能来不及落盘。下次启动会将遗留的 `RUNNING` 任务标为 `FAILED`，保留进度和已有全量完成标记。H2 有远程会话时会跳过自动恢复，以免改动其他实例的任务。请勿让多个迁移服务共用同一份 H2。恢复记录只说明终态缺失，已提交的业务数据需要单独核对。

| 迁移路径 | 配置项 | 默认文件 |
| --- | --- | --- |
| 2pg | `sync.postgresql.metadata-url` | `./data/sync-meta-postgresql-kdts.mv.db` |
| 2金仓 | `sync.kingbase.metadata-url` | `./data/sync-meta-kingbase.mv.db` |

更换任一数据库端点时，给相应的 `metadata-url` 取独立文件名。H2 中存放以下记录。

1. **sync_table_metadata** - 表同步元数据
   - 源表和目标表映射
   - 主键信息
   - 最后同步的 ID
   - 最后核对时间

2. **sync_check_diff_log** - 数据差异日志
   - 记录所有发现的数据差异
   - 包括字段名、源值、目标值
   - 是否已修复

3. **sync_task_status** - 任务状态
   - 任务 ID 和状态
   - 当前阶段和进度
   - 统计信息

## 配置说明

### 同步设置

```yaml
sync:
  settings:
    batch-size: 1000              # 批量插入大小
    fetch-size: 500               # 查询游标大小
    check-batch-size: 100         # 数据核对批次大小
    truncate-no-pk-tables: true   # 增量轮次重载无主键表
```

### 忽略配置

`sync.source.ignore-fulltext-indexes` 默认为 `false`。源库类型为 `mysql` 时，将它设为 `true` 可在 2pg 和 2金仓的结构迁移中跳过 `FULLTEXT` 索引及其注释。普通索引和唯一索引继续迁移，目标库中已存在的索引会保留。

库规则匹配库名，表规则匹配完整的 `库名.表名`。匹配忽略大小写，`%` 和 `*` 表示任意字符串，`_` 按普通字符匹配。自定义忽略列表时，把系统库和现有需要忽略的表规则一并写入。

`sync.ignore.tables` 跳过整张表。新增的 `sync.ignore.table-data` 默认是空列表。匹配的表保留结构、索引和约束，跳过全量写入、手动和自动增量写入以及数据核对。已迁入的历史数据会保留。要让所有 XXL-JOB 日志表只迁移结构，可添加 `"%.xxl_job_log"`。

```yaml
sync:
  ignore:
    databases:
      - information_schema
      - mysql
      - performance_schema
      - sys
      - test_%                    # 忽略以 test_ 开头的数据库
    tables:
      - "%.temp_%"               # 忽略所有库中以 temp_ 开头的表
      - "test_db.%"              # 忽略 test_db 中的所有表
    table-data:
      - "%.xxl_job_log"         # XXL-JOB 日志表只迁移结构
```

逐行核对仅适用于有主键表。无主键表首次会全量重载，后续 `truncate-no-pk-tables: true` 时在每轮增量清空目标表并重新装载，设为 `false` 时增量跳过。

MySQL 单列整型主键表按 `sync.settings.check-batch-size` 分页核对，每张表使用一个可重复读事务，分页游标保留无符号大整数精度。源主键为空、重复或倒退时会停止本表核对并回滚本表修复。读取异常的源连接会从 Hikari 连接池移除。复合主键等其他表保留原核对方式。不同表的快照时间可能不同，正式切换前仍需在停写窗口复核。

## 性能优化

- **并发上限**：取较小连接池的容量减去 5，最少允许一个任务
- **批量操作**：使用 JDBC 批量插入和更新
- **游标查询**：大表使用游标分批读取，避免内存溢出
- **连接池**：HikariCP 尝试根据两端数据库的连接限制和预留连接数动态调整容量

## 故障排查

### 查看日志

日志输出到控制台，包含详细的执行信息：

```
2024-01-01 10:00:00 [main] INFO  c.s.m.s.SyncOrchestrator - 同步任务启动: SYNC-a1b2c3d4
2024-01-01 10:00:01 [main] INFO  c.s.m.s.DDLSyncService - 发现 5 个数据库
2024-01-01 10:00:02 [main] INFO  c.s.m.s.DDLSyncService - 数据库 mydb 中有 10 个表
...
```

### H2 控制台

在所用服务端口访问 `/h2-console`，例如 `http://127.0.0.1:58321/h2-console`。JDBC URL 填写该实例实际配置的 `metadata-url`，用户名为 `sa`，密码留空。

### 常见问题

**Q: 启动失败，提示连接数据库失败？**

A: 检查启动命令加载的 YAML、当前终端的数据库环境变量和两端网络连接。KDTS 启动失败时，检查工作目录下的 `KDTS-CLI`，或检查已覆盖的安装路径。2pg 使用 `conf/datasource-mysql_to_pg.yml`，2金仓使用 `conf/datasource-mysql.yml`。

**Q: 增量同步没有同步新数据？**

A: 先确认实例仍使用原来的 H2 URL。有整数主键水位的表可在 `sync_table_metadata` 查看 `last_sync_id`。无主键表检查 `truncate-no-pk-tables`。

**Q: 数据核对发现很多差异？**

A: 检查 `sync_check_diff_log` 表查看具体差异，可能是数据类型转换问题。

**Q: 多次启动会重复导入数据吗？**

A: 有主键的表使用 `ON CONFLICT DO UPDATE`，主键冲突时更新已有行。无主键的表执行重载时会先清空目标表。

## 开发者

如需修改代码，项目结构如下：

```
src/main/java/com/sync/mysql2pgsql/
├── Mysql2pgsqlApplication.java       # 主类
├── config/                            # 配置类
│   ├── SyncProperties.java
│   └── DataSourceConfig.java
├── controller/                        # REST 控制器
│   └── SyncController.java
├── converter/                         # DDLConverter 接口和两种 KDTS 转换器
├── service/                           # 核心服务
│   ├── SyncOrchestrator.java         # 同步编排
│   ├── DDLSyncService.java           # DDL 同步
│   ├── DataSyncService.java          # 全量同步
│   ├── IncrementalSyncService.java   # 增量同步
│   └── DataCheckService.java         # 数据核对
├── model/                             # 数据模型
├── repository/                        # 数据访问
│   └── MetadataRepository.java
└── util/                              # 工具类
    └── SqlUtils.java
```

## 许可证

MIT License
