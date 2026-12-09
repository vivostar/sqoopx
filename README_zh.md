# sqoopx

[English](./README.md) | **中文**

`sqoopx` 是基于 Apache Sqoop 1.4.7 重构的轻量级数据同步工具，专注于关系型数据库（PostgreSQL、GaussDB、MySQL、Oracle）与 HDFS 上 Hive/Spark 表底层存储（Parquet / ORC）之间的双向导入导出。

| 维度 | Apache Sqoop 1.4.7 | sqoopx |
| :--- | :--- | :--- |
| 记录序列化 | 运行期生成 `.java` 并调用 `javac` 动态编译打包（`org.apache.sqoop.orm`） | 零代码生成：`TableSchema`（Base64）+ `GenericSqoopRecord` 驱动，不依赖 JDK 与 `/tmp` 执行权限 |
| 列式格式实现 | 依赖 Kite SDK / Avro 间接写 Parquet，无原生 ORC | 原生 `parquet-hadoop` 1.12.2 与 `orc-mapreduce` 1.7.8 Map-only 并发读写，导出支持 `PAR1`/`ORC` 魔数自动识别 |
| 功能与依赖范围 | 内含 HBase、Accumulo、HCatalog、Avro、Mainframe、OraOop、Ivy | 移除上述冗余模块与 Ivy，仅保留 JDBC 与 Parquet/ORC 核心链路，依赖由 Maven 管理 |
| 构建与运行时 | Ivy 单线程拉取、ISO-8859-1 编码 | Maven（`pom.xml`）管理依赖，Ant（`build.xml`，UTF-8）驱动构建；支持 Hadoop 2.x/3.x 与 Hive 3.1.3 |

## 环境要求与构建步骤

- 构建环境：Java 8+、Apache Maven 3.x、Apache Ant 1.9+
- 运行环境：Java 8+（仅需 JRE）、Hadoop 2.x / 3.x；运行时通过 `HADOOP_CLASSPATH` 和 `-libjars` 挂载对应数据库 JDBC 驱动。

```bash
# 清理并编译主源码（自动调用 Maven 拉取依赖至 build/lib/）
ant clean compile

# 打包核心产物 build/sqoop-1.4.7.jar
ant jar

# 运行核心单元测试
ant test -Dtestcase=TestGenericSqoopRecord
ant test -Dtestcase=TestParquetAndOrcMappers
ant test -Dtestcase=TestSqoopxCliRouting
```

## 快速开始

```bash
# 1. PostgreSQL / GaussDB 导入为 HDFS Parquet
sqoop import -libjars /path/to/postgresql.jar \
  --connect jdbc:postgresql://host:5432/db --username user --password pass \
  --table orders --split-by id --num-mappers 4 \
  --target-dir /warehouse/orders_parquet --as-parquetfile

# 2. MySQL 导入为 HDFS ORC（启用压缩）
sqoop import -libjars /path/to/mysql-connector-java.jar \
  --connect jdbc:mysql://host:3306/db --username user --password pass \
  --table orders --split-by id --num-mappers 4 \
  --target-dir /warehouse/orders_orc --as-orcfile --compress --compression-codec snappy

# 3. HDFS Parquet 显式指定格式导出至 PostgreSQL / GaussDB
sqoop export -libjars /path/to/postgresql.jar \
  --connect jdbc:postgresql://host:5432/db --username user --password pass \
  --table orders_bak --export-dir /warehouse/orders_parquet \
  --as-parquetfile --batch --num-mappers 4

# 4. HDFS ORC 导出至 Oracle（省略格式参数时按文件头魔数 PAR1 / ORC 自动识别）
sqoop export -libjars /path/to/ojdbc8.jar \
  --connect jdbc:oracle:thin:@host:1521:orcl --username user --password pass \
  --table ORDERS_BAK --export-dir /warehouse/orders_orc --num-mappers 4
```

## 参数兼容说明

- **核心支持参数**：`--connect`、`--driver`、`--username`、`--password` / `--password-file`、`--table`、`--query`（`-e`）、`--columns`、`--where`、`--split-by`、`--boundary-query`、`--num-mappers`（`-m`）、`--target-dir`、`--warehouse-dir`、`--delete-target-dir`、`--export-dir`、`--batch`、`--compress`、`--compression-codec`、`--as-parquetfile`、`--as-orcfile`。
- **兼容占位参数（No-op）**：保留 `--bindir`、`--outdir`、`--class-name`、`--package-name`、`--jar-file` 的命令行解析但不执行代码生成，便于存量调度脚本平滑迁移。
- **已移除参数**：`--hbase-*`、`--accumulo-*`、`--hcatalog-*`、`--as-avrodatafile`、`--as-sequencefile`、`--as-textfile`、`import-mainframe` 子命令。

## 架构简述

1. **元数据探测（Client）**：`ImportTool` / `ExportTool` 调用 `CodeGenTool.generateORM()`，通过 `ConnManager` 提取表或自定义查询的列名、JDBC 类型、精度（precision/scale）与数据库类型名，构建 `TableSchema`。
2. **配置分发（Client -> MR）**：`TableSchema` 通过 `Writable` 序列化为 Base64 字符串写入 Hadoop `Configuration`（`sqoopx.table.schema`），并据此生成 Parquet `MessageType`（`ExampleOutputFormat.setSchema`）或 ORC `TypeDescription`（`orc.mapred.output.schema`）。
3. **通用行载体（Map Container）**：`DBConfiguration.setInputClass` 固定为 `GenericSqoopRecord`（继承 `SqoopRecord` 并实现 `Configurable`），在容器初始化时自动从 `Configuration` 反序列化 `TableSchema`，直接复用 `DataDrivenDBRecordReader` 与 `AsyncSqlRecordWriter` 完成 JDBC 读写。
4. **原生列式转换（Map-only）**：导入由 `ParquetImportMapper` / `OrcImportMapper` 将 `GenericSqoopRecord` 转为 Parquet `Group` 或 ORC `OrcStruct` 写出；导出由 `ParquetExportMapper` / `OrcExportMapper` 反向转换并输出 `(GenericSqoopRecord, NullWritable)` 写入目标库。
