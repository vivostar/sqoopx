# sqoopx

**English** | [中文](./README_zh.md)

`sqoopx` is a lightweight data transfer tool refactored from Apache Sqoop 1.4.7, focused on bidirectional import and export between relational databases (PostgreSQL, GaussDB, MySQL, Oracle) and Hive/Spark columnar storage (Parquet / ORC) on HDFS.

| Aspect | Apache Sqoop 1.4.7 | sqoopx |
| :--- | :--- | :--- |
| Record Serialization | Generates `.java` sources and invokes `javac` at runtime (`org.apache.sqoop.orm`) | Zero codegen: `TableSchema` (Base64) + `GenericSqoopRecord`; no JDK or executable `/tmp` required |
| Columnar Formats | Parquet via Kite SDK / Avro; no native ORC | Native `parquet-hadoop` 1.12.2 and `orc-mapreduce` 1.7.8 Map-only I/O; export auto-detects `PAR1`/`ORC` magic bytes |
| Scope & Dependencies | Includes HBase, Accumulo, HCatalog, Avro, Mainframe, OraOop, Ivy | Removed unused modules and Ivy; focused on JDBC + Parquet/ORC with Maven-managed dependencies |
| Build & Runtime | Ivy single-threaded fetch, ISO-8859-1 encoding | Maven (`pom.xml`) + Ant (`build.xml`, UTF-8); supports Hadoop 2.x/3.x and Hive 3.1.3 |

## Requirements & Build

- Build: Java 8+, Apache Maven 3.x, Apache Ant 1.9+
- Runtime: Java 8+ (JRE only), Hadoop 2.x / 3.x; supply database JDBC drivers via `HADOOP_CLASSPATH` and `-libjars`.

```bash
# Clean and compile main sources (Maven automatically fetches dependencies into build/lib/)
ant clean compile

# Build core artifact build/sqoop-1.4.7.jar
ant jar

# Run core unit tests
ant test -Dtestcase=TestGenericSqoopRecord
ant test -Dtestcase=TestParquetAndOrcMappers
ant test -Dtestcase=TestSqoopxCliRouting
```

## Quick Start

```bash
# 1. Import from PostgreSQL / GaussDB to HDFS Parquet
sqoop import -libjars /path/to/postgresql.jar \
  --connect jdbc:postgresql://host:5432/db --username user --password pass \
  --table orders --split-by id --num-mappers 4 \
  --target-dir /warehouse/orders_parquet --as-parquetfile

# 2. Import from MySQL to HDFS ORC with compression
sqoop import -libjars /path/to/mysql-connector-java.jar \
  --connect jdbc:mysql://host:3306/db --username user --password pass \
  --table orders --split-by id --num-mappers 4 \
  --target-dir /warehouse/orders_orc --as-orcfile --compress --compression-codec snappy

# 3. Export HDFS Parquet to PostgreSQL / GaussDB with explicit format flag
sqoop export -libjars /path/to/postgresql.jar \
  --connect jdbc:postgresql://host:5432/db --username user --password pass \
  --table orders_bak --export-dir /warehouse/orders_parquet \
  --as-parquetfile --batch --num-mappers 4

# 4. Export HDFS ORC to Oracle (format auto-detected from PAR1 / ORC magic bytes when omitted)
sqoop export -libjars /path/to/ojdbc8.jar \
  --connect jdbc:oracle:thin:@host:1521:orcl --username user --password pass \
  --table ORDERS_BAK --export-dir /warehouse/orders_orc --num-mappers 4
```

## CLI Compatibility

- **Supported core options**: `--connect`, `--driver`, `--username`, `--password` / `--password-file`, `--table`, `--query` (`-e`), `--columns`, `--where`, `--split-by`, `--boundary-query`, `--num-mappers` (`-m`), `--target-dir`, `--warehouse-dir`, `--delete-target-dir`, `--export-dir`, `--batch`, `--compress`, `--compression-codec`, `--as-parquetfile`, `--as-orcfile`.
- **Legacy no-op options**: `--bindir`, `--outdir`, `--class-name`, `--package-name`, and `--jar-file` are still parsed without triggering code generation, allowing existing schedules to migrate without breaking.
- **Removed options**: `--hbase-*`, `--accumulo-*`, `--hcatalog-*`, `--as-avrodatafile`, `--as-sequencefile`, `--as-textfile`, and the `import-mainframe` subcommand.

## Architecture Overview

1. **Metadata Probing (Client)**: `ImportTool` / `ExportTool` calls `CodeGenTool.generateORM()`, using `ConnManager` to inspect column names, JDBC types, precision/scale, and database type names into a `TableSchema`.
2. **Schema Distribution (Client -> MR)**: `TableSchema` is serialized via `Writable` + Base64 into Hadoop `Configuration` (`sqoopx.table.schema`), and translated into Parquet `MessageType` (`ExampleOutputFormat.setSchema`) or ORC `TypeDescription` (`orc.mapred.output.schema`).
3. **Generic Row Carrier (Map Container)**: `DBConfiguration.setInputClass` is fixed to `GenericSqoopRecord` (extends `SqoopRecord`, implements `Configurable`), which auto-loads `TableSchema` from `Configuration` and directly reuses `DataDrivenDBRecordReader` and `AsyncSqlRecordWriter` for JDBC I/O.
4. **Native Columnar Conversion (Map-only)**: `ParquetImportMapper` / `OrcImportMapper` convert `GenericSqoopRecord` to Parquet `Group` / ORC `OrcStruct` on import; `ParquetExportMapper` / `OrcExportMapper` perform the reverse conversion and emit `(GenericSqoopRecord, NullWritable)` on export.
