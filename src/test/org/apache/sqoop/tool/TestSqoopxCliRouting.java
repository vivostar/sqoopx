/**
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.sqoop.tool;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

import java.io.File;
import java.io.FileOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.sqoop.SqoopOptions.FileLayout;
import org.apache.sqoop.mapreduce.DataDrivenImportJob;
import org.apache.sqoop.mapreduce.JdbcExportJob;
import org.apache.sqoop.mapreduce.orc.OrcExportJob;
import org.apache.sqoop.mapreduce.orc.OrcImportJob;
import org.apache.sqoop.mapreduce.parquet.ParquetExportJob;
import org.apache.sqoop.mapreduce.parquet.ParquetImportJob;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import com.cloudera.sqoop.SqoopOptions;
import com.cloudera.sqoop.SqoopOptions.InvalidOptionsException;
import com.cloudera.sqoop.manager.ExportJobContext;
import com.cloudera.sqoop.manager.ImportJobContext;

/**
 * 集成路由单元测试：验证 sqoopx 命令行参数解析（--as-parquetfile / --as-orcfile）、
 * 旧代码生成兼容参数以及 Export 目录文件魔数（PAR1 / ORC）自动识别路由逻辑。
 */
public class TestSqoopxCliRouting {

  @Rule
  public TemporaryFolder tempFolder = new TemporaryFolder();

  /** 暴露受保护路由工厂方法的测试子类 */
  private static class TestableImportTool extends ImportTool {
    DataDrivenImportJob buildJob(SqoopOptions opts, ImportJobContext ctx) {
      return createImportJob(opts, ctx);
    }
  }

  /** 暴露受保护导出路由方法的测试子类 */
  private static class TestableExportTool extends ExportTool {
    FileLayout resolveLayout(SqoopOptions opts) throws IOException {
      return resolveExportFileLayout(opts);
    }

    JdbcExportJob buildJob(SqoopOptions opts, ExportJobContext ctx) throws IOException {
      return createExportJob(opts, ctx);
    }
  }

  private void writeBytes(File file, byte[] bytes) throws IOException {
    FileOutputStream fos = new FileOutputStream(file);
    try {
      fos.write(bytes);
    } finally {
      fos.close();
    }
  }

  @Test
  public void testImportCliParquetAndOrcRoutingAndLegacyNoOpArgs() throws Exception {
    // 1. 测试 --as-parquetfile 及兼容历史参数 --bindir / --outdir / --class-name
    TestableImportTool parquetTool = new TestableImportTool();
    SqoopOptions parquetOpts = parquetTool.parseArguments(
        new String[] {
            "--connect", "jdbc:postgresql://localhost:5432/demo",
            "--table", "orders",
            "--target-dir", "/data/orders_parquet",
            "--as-parquetfile",
            "--bindir", "/tmp/legacy-bin",
            "--outdir", "/tmp/legacy-src",
            "--class-name", "LegacyOrderRecord"
        },
        new Configuration(false), null, false);
    parquetTool.validateOptions(parquetOpts);

    assertEquals(FileLayout.ParquetFile, parquetOpts.getFileLayout());
    assertTrue(parquetOpts.getJarOutputDir().startsWith("/tmp/legacy-bin"));
    assertTrue(parquetOpts.getCodeOutputDir().startsWith("/tmp/legacy-src"));
    assertEquals("LegacyOrderRecord", parquetOpts.getClassName());

    ImportJobContext parquetCtx = new ImportJobContext(
        "orders", null, parquetOpts, new Path("/data/orders_parquet"));
    DataDrivenImportJob parquetJob = parquetTool.buildJob(parquetOpts, parquetCtx);
    assertEquals(ParquetImportJob.class, parquetJob.getClass());

    // 2. 测试 --as-orcfile 正确映射到 FileLayout.OrcFile 并路由至 OrcImportJob
    TestableImportTool orcTool = new TestableImportTool();
    SqoopOptions orcOpts = orcTool.parseArguments(
        new String[] {
            "--connect", "jdbc:mysql://localhost:3306/demo",
            "--table", "orders",
            "--target-dir", "/data/orders_orc",
            "--as-orcfile"
        },
        new Configuration(false), null, false);
    orcTool.validateOptions(orcOpts);

    assertEquals(FileLayout.OrcFile, orcOpts.getFileLayout());
    ImportJobContext orcCtx = new ImportJobContext(
        "orders", null, orcOpts, new Path("/data/orders_orc"));
    DataDrivenImportJob orcJob = orcTool.buildJob(orcOpts, orcCtx);
    assertEquals(OrcImportJob.class, orcJob.getClass());

    // 3. 测试同时传入 --as-parquetfile 与 --as-orcfile 抛出参数冲突异常
    TestableImportTool conflictTool = new TestableImportTool();
    try {
      conflictTool.parseArguments(
          new String[] {
              "--connect", "jdbc:mysql://localhost:3306/demo",
              "--table", "orders",
              "--as-parquetfile",
              "--as-orcfile"
          },
          new Configuration(false), null, false);
      fail("同时指定 --as-parquetfile 和 --as-orcfile 应抛出 InvalidOptionsException");
    } catch (InvalidOptionsException expected) {
      assertTrue(expected.getMessage().contains("as-parquetfile"));
    }
  }

  @Test
  public void testExportCliExplicitFormatFlags() throws Exception {
    File orcDir = tempFolder.newFolder("explicit_override_dir");
    writeBytes(new File(orcDir, "part-00000.orc"),
        "ORC\u0001dummy-orc-payload".getBytes(StandardCharsets.ISO_8859_1));

    // 显式指定 --as-orcfile
    TestableExportTool orcTool = new TestableExportTool();
    SqoopOptions orcOpts = orcTool.parseArguments(
        new String[] {
            "--connect", "jdbc:postgresql://localhost:5432/demo",
            "--table", "orders",
            "--export-dir", orcDir.getAbsolutePath(),
            "--as-orcfile"
        },
        new Configuration(false), null, false);
    orcTool.validateOptions(orcOpts);
    assertEquals(FileLayout.OrcFile, orcOpts.getFileLayout());
    assertEquals(OrcExportJob.class,
        orcTool.buildJob(orcOpts, new ExportJobContext("orders", null, orcOpts)).getClass());

    // 显式指定 --as-parquetfile 时优先遵循显式参数
    TestableExportTool parquetTool = new TestableExportTool();
    SqoopOptions parquetOpts = parquetTool.parseArguments(
        new String[] {
            "--connect", "jdbc:postgresql://localhost:5432/demo",
            "--table", "orders",
            "--export-dir", orcDir.getAbsolutePath(),
            "--as-parquetfile"
        },
        new Configuration(false), null, false);
    parquetTool.validateOptions(parquetOpts);
    assertEquals(FileLayout.ParquetFile, parquetTool.resolveLayout(parquetOpts));
    assertEquals(ParquetExportJob.class,
        parquetTool.buildJob(parquetOpts, new ExportJobContext("orders", null, parquetOpts))
            .getClass());

    // 同时指定 --as-parquetfile 与 --as-orcfile 抛出冲突异常
    TestableExportTool conflictTool = new TestableExportTool();
    try {
      conflictTool.parseArguments(
          new String[] {
              "--connect", "jdbc:postgresql://localhost:5432/demo",
              "--table", "orders",
              "--export-dir", orcDir.getAbsolutePath(),
              "--as-parquetfile",
              "--as-orcfile"
          },
          new Configuration(false), null, false);
      fail("Export 同时指定两种格式参数应抛出 InvalidOptionsException");
    } catch (InvalidOptionsException expected) {
      assertTrue(expected.getMessage().contains("as-orcfile"));
    }
  }

  @Test
  public void testExportMagicNumberAutoDetectionRouting() throws Exception {
    Configuration localConf = new Configuration();
    localConf.set("fs.defaultFS", "file:///");

    // 1. 构造含空 _SUCCESS 文件与 PAR1 魔数数据文件的目录，验证自动路由至 ParquetExportJob
    File parquetDir = tempFolder.newFolder("auto_parquet_dir");
    writeBytes(new File(parquetDir, "_SUCCESS"), new byte[0]);
    writeBytes(new File(parquetDir, "part-m-00000.parquet"),
        new byte[] { 'P', 'A', 'R', '1', 0x00, 0x01, 0x02 });

    assertEquals(FileLayout.ParquetFile,
        ExportTool.detectFileLayoutFromMagic(localConf, new Path(parquetDir.getAbsolutePath())));

    TestableExportTool autoParquetTool = new TestableExportTool();
    SqoopOptions autoParquetOpts = autoParquetTool.parseArguments(
        new String[] {
            "--connect", "jdbc:oracle:thin:@localhost:1521:xe",
            "--table", "ORDERS",
            "--export-dir", parquetDir.getAbsolutePath()
        },
        new Configuration(localConf), null, false);
    autoParquetTool.validateOptions(autoParquetOpts);
    assertEquals(FileLayout.ParquetFile, autoParquetTool.resolveLayout(autoParquetOpts));
    assertEquals(ParquetExportJob.class,
        autoParquetTool.buildJob(autoParquetOpts,
            new ExportJobContext("ORDERS", null, autoParquetOpts)).getClass());

    // 2. 构造含空 _SUCCESS 文件与 ORC 魔数数据文件的目录，验证未传格式参数时自动路由至 OrcExportJob
    File orcDir = tempFolder.newFolder("auto_orc_dir");
    writeBytes(new File(orcDir, "_SUCCESS"), new byte[0]);
    writeBytes(new File(orcDir, ".hidden.tmp"), new byte[] { 'P', 'A', 'R', '1' });
    writeBytes(new File(orcDir, "part-m-00000.orc"),
        new byte[] { 'O', 'R', 'C', 0x12, 0x34 });

    assertEquals(FileLayout.OrcFile,
        ExportTool.detectFileLayoutFromMagic(localConf, new Path(orcDir.getAbsolutePath())));

    TestableExportTool autoOrcTool = new TestableExportTool();
    SqoopOptions autoOrcOpts = autoOrcTool.parseArguments(
        new String[] {
            "--connect", "jdbc:postgresql://localhost:5432/gaussdb",
            "--table", "orders",
            "--export-dir", orcDir.getAbsolutePath()
        },
        new Configuration(localConf), null, false);
    autoOrcTool.validateOptions(autoOrcOpts);
    assertEquals(FileLayout.OrcFile, autoOrcTool.resolveLayout(autoOrcOpts));
    assertEquals(OrcExportJob.class,
        autoOrcTool.buildJob(autoOrcOpts,
            new ExportJobContext("orders", null, autoOrcOpts)).getClass());

    // 3. 未知魔数返回 null
    File unknownDir = tempFolder.newFolder("unknown_magic_dir");
    writeBytes(new File(unknownDir, "part-00000.txt"),
        "1,hello,world\n".getBytes(StandardCharsets.UTF_8));
    assertNull(ExportTool.detectFileLayoutFromMagic(
        localConf, new Path(unknownDir.getAbsolutePath())));
  }
}
