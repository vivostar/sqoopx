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

package org.apache.sqoop.mapreduce;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.mockito.Matchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.io.IOException;
import java.math.BigDecimal;
import java.sql.Date;
import java.sql.Timestamp;
import java.sql.Types;
import java.util.ArrayList;
import java.util.List;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.NullWritable;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.orc.OrcConf;
import org.apache.orc.mapred.OrcStruct;
import org.apache.orc.mapreduce.OrcInputFormat;
import org.apache.orc.mapreduce.OrcOutputFormat;
import org.apache.parquet.example.data.Group;
import org.apache.parquet.hadoop.example.ExampleInputFormat;
import org.apache.parquet.hadoop.example.ExampleOutputFormat;
import org.apache.parquet.hadoop.example.GroupWriteSupport;
import org.apache.parquet.schema.MessageType;
import org.apache.sqoop.lib.GenericSqoopRecord;
import org.apache.sqoop.lib.SqoopRecord;
import org.apache.sqoop.lib.TableSchema;
import org.apache.sqoop.mapreduce.orc.OrcExportJob;
import org.apache.sqoop.mapreduce.orc.OrcExportMapper;
import org.apache.sqoop.mapreduce.orc.OrcImportJob;
import org.apache.sqoop.mapreduce.orc.OrcImportMapper;
import org.apache.sqoop.mapreduce.parquet.ParquetExportJob;
import org.apache.sqoop.mapreduce.parquet.ParquetExportMapper;
import org.apache.sqoop.mapreduce.parquet.ParquetImportJob;
import org.apache.sqoop.mapreduce.parquet.ParquetImportMapper;
import org.junit.Test;
import org.mockito.invocation.InvocationOnMock;
import org.mockito.stubbing.Answer;

import com.cloudera.sqoop.SqoopOptions;
import com.cloudera.sqoop.manager.ConnManager;
import com.cloudera.sqoop.manager.ExportJobContext;
import com.cloudera.sqoop.manager.ImportJobContext;
import com.cloudera.sqoop.mapreduce.ExportJobBase;
import com.cloudera.sqoop.mapreduce.db.DBConfiguration;
import com.cloudera.sqoop.mapreduce.db.DataDrivenDBInputFormat;

/**
 * Unit tests verifying bidirectional Parquet/ORC Mapper data conversion and
 * zero-codegen Job configuration for ParquetImportJob, ParquetExportJob,
 * OrcImportJob, and OrcExportJob.
 */
public class TestParquetAndOrcMappers {

  private static class TestableParquetImportMapper extends ParquetImportMapper {
    void invokeSetup(Context ctx) throws IOException, InterruptedException {
      setup(ctx);
    }

    void invokeMap(LongWritable key, SqoopRecord val, Context ctx)
        throws IOException, InterruptedException {
      map(key, val, ctx);
    }

    boolean hasGroupFactory() {
      return getGroupFactory() != null;
    }
  }

  private static class TestableParquetExportMapper extends ParquetExportMapper {
    void invokeSetup(Context ctx) throws IOException, InterruptedException {
      setup(ctx);
    }

    void invokeMap(Void key, Group val, Context ctx)
        throws IOException, InterruptedException {
      map(key, val, ctx);
    }
  }

  private static class TestableOrcImportMapper extends OrcImportMapper {
    void invokeSetup(Context ctx) throws IOException, InterruptedException {
      setup(ctx);
    }

    void invokeMap(LongWritable key, SqoopRecord val, Context ctx)
        throws IOException, InterruptedException {
      map(key, val, ctx);
    }
  }

  private static class TestableOrcExportMapper extends OrcExportMapper {
    void invokeSetup(Context ctx) throws IOException, InterruptedException {
      setup(ctx);
    }

    void invokeMap(NullWritable key, OrcStruct val, Context ctx)
        throws IOException, InterruptedException {
      map(key, val, ctx);
    }
  }

  private TableSchema buildSchema() {
    TableSchema schema = new TableSchema("events");
    schema.addColumn("id", Types.BIGINT, 19, 0, "BIGINT");
    schema.addColumn("active", Types.BOOLEAN, 1, 0, "BOOLEAN");
    schema.addColumn("score", Types.DOUBLE, 15, 0, "DOUBLE");
    schema.addColumn("amount", Types.DECIMAL, 14, 4, "DECIMAL");
    schema.addColumn("event_date", Types.DATE, 10, 0, "DATE");
    schema.addColumn("event_ts", Types.TIMESTAMP, 26, 6, "TIMESTAMP");
    schema.addColumn("payload", Types.VARBINARY, 64, 0, "VARBINARY");
    schema.addColumn("title", Types.VARCHAR, 128, 0, "VARCHAR");
    return schema;
  }

  private GenericSqoopRecord buildPopulatedRecord(TableSchema schema) {
    Timestamp ts = Timestamp.valueOf("2025-03-10 08:15:30.123456");
    ts.setNanos(123456789);

    GenericSqoopRecord rec = new GenericSqoopRecord(schema);
    rec.setField("id", Long.valueOf(42L));
    rec.setField("active", Boolean.TRUE);
    rec.setField("score", Double.valueOf(98.5d));
    rec.setField("amount", new BigDecimal("-1024.5678"));
    rec.setField("event_date", Date.valueOf("2025-03-10"));
    rec.setField("event_ts", ts);
    rec.setField("payload", new byte[] { 0x0A, 0x0B, (byte) 0xFF });
    rec.setField("title", "sqoopx-row");
    return rec;
  }

  private GenericSqoopRecord buildAllNullRecord(TableSchema schema) {
    return new GenericSqoopRecord(schema);
  }

  private void assertRecordEquals(GenericSqoopRecord expected, GenericSqoopRecord actual) {
    assertEquals(expected.getValue(0), actual.getValue(0));
    assertEquals(expected.getValue(1), actual.getValue(1));
    assertEquals(expected.getValue(2), actual.getValue(2));
    if (expected.getValue(3) == null) {
      assertNull(actual.getValue(3));
    } else {
      assertEquals(0, ((BigDecimal) expected.getValue(3))
          .compareTo((BigDecimal) actual.getValue(3)));
    }
    assertEquals(expected.getValue(4), actual.getValue(4));
    assertEquals(expected.getValue(5), actual.getValue(5));
    if (expected.getValue(6) == null) {
      assertNull(actual.getValue(6));
    } else {
      assertArrayEquals((byte[]) expected.getValue(6), (byte[]) actual.getValue(6));
    }
    assertEquals(expected.getValue(7), actual.getValue(7));
  }

  @Test
  @SuppressWarnings("unchecked")
  public void testParquetImportAndExportMapperRoundTrip() throws Exception {
    TableSchema schema = buildSchema();
    Configuration conf = new Configuration(false);
    schema.writeToConf(conf);
    MessageType parquetSchema = schema.toParquetMessageType();
    GroupWriteSupport.setSchema(parquetSchema, conf);

    final List<Group> importedGroups = new ArrayList<Group>();
    Mapper<LongWritable, SqoopRecord, Void, Group>.Context importCtx =
        mock(Mapper.Context.class);
    when(importCtx.getConfiguration()).thenReturn(conf);
    doAnswer(new Answer<Void>() {
      @Override
      public Void answer(InvocationOnMock inv) {
        assertNull(inv.getArguments()[0]);
        importedGroups.add((Group) inv.getArguments()[1]);
        return null;
      }
    }).when(importCtx).write(any(Void.class), any(Group.class));

    TestableParquetImportMapper importMapper = new TestableParquetImportMapper();
    importMapper.invokeSetup(importCtx);
    assertEquals(true, importMapper.hasGroupFactory());

    GenericSqoopRecord row1 = buildPopulatedRecord(schema);
    GenericSqoopRecord row2 = buildAllNullRecord(schema);
    importMapper.invokeMap(new LongWritable(0L), row1, importCtx);
    importMapper.invokeMap(new LongWritable(1L), row2, importCtx);

    assertEquals(2, importedGroups.size());

    final List<GenericSqoopRecord> exportedRecords = new ArrayList<GenericSqoopRecord>();
    Mapper<Void, Group, SqoopRecord, NullWritable>.Context exportCtx =
        mock(Mapper.Context.class);
    when(exportCtx.getConfiguration()).thenReturn(conf);
    doAnswer(new Answer<Void>() {
      @Override
      public Void answer(InvocationOnMock inv) throws CloneNotSupportedException {
        GenericSqoopRecord emitted = (GenericSqoopRecord) inv.getArguments()[0];
        assertEquals(NullWritable.get(), inv.getArguments()[1]);
        // Clone just like AsyncSqlRecordWriter buffers emitted records.
        exportedRecords.add((GenericSqoopRecord) emitted.clone());
        return null;
      }
    }).when(exportCtx).write(any(SqoopRecord.class), any(NullWritable.class));

    TestableParquetExportMapper exportMapper = new TestableParquetExportMapper();
    exportMapper.invokeSetup(exportCtx);
    for (Group group : importedGroups) {
      exportMapper.invokeMap(null, group, exportCtx);
    }

    assertEquals(2, exportedRecords.size());
    assertRecordEquals(row1, exportedRecords.get(0));
    assertRecordEquals(row2, exportedRecords.get(1));
  }

  @Test
  @SuppressWarnings("unchecked")
  public void testOrcImportAndExportMapperRoundTrip() throws Exception {
    TableSchema schema = buildSchema();
    Configuration conf = new Configuration(false);
    schema.writeToConf(conf);
    conf.set(OrcConf.MAPRED_OUTPUT_SCHEMA.getAttribute(),
        schema.toOrcTypeDescription().toString());

    final List<OrcStruct> importedStructs = new ArrayList<OrcStruct>();
    Mapper<LongWritable, SqoopRecord, NullWritable, OrcStruct>.Context importCtx =
        mock(Mapper.Context.class);
    when(importCtx.getConfiguration()).thenReturn(conf);
    doAnswer(new Answer<Void>() {
      @Override
      public Void answer(InvocationOnMock inv) {
        assertEquals(NullWritable.get(), inv.getArguments()[0]);
        importedStructs.add((OrcStruct) inv.getArguments()[1]);
        return null;
      }
    }).when(importCtx).write(any(NullWritable.class), any(OrcStruct.class));

    TestableOrcImportMapper importMapper = new TestableOrcImportMapper();
    importMapper.invokeSetup(importCtx);

    GenericSqoopRecord row1 = buildPopulatedRecord(schema);
    GenericSqoopRecord row2 = buildAllNullRecord(schema);
    importMapper.invokeMap(new LongWritable(0L), row1, importCtx);
    importMapper.invokeMap(new LongWritable(1L), row2, importCtx);

    assertEquals(2, importedStructs.size());

    final List<GenericSqoopRecord> exportedRecords = new ArrayList<GenericSqoopRecord>();
    Mapper<NullWritable, OrcStruct, SqoopRecord, NullWritable>.Context exportCtx =
        mock(Mapper.Context.class);
    when(exportCtx.getConfiguration()).thenReturn(conf);
    doAnswer(new Answer<Void>() {
      @Override
      public Void answer(InvocationOnMock inv) throws CloneNotSupportedException {
        GenericSqoopRecord emitted = (GenericSqoopRecord) inv.getArguments()[0];
        assertEquals(NullWritable.get(), inv.getArguments()[1]);
        exportedRecords.add((GenericSqoopRecord) emitted.clone());
        return null;
      }
    }).when(exportCtx).write(any(SqoopRecord.class), any(NullWritable.class));

    TestableOrcExportMapper exportMapper = new TestableOrcExportMapper();
    exportMapper.invokeSetup(exportCtx);
    for (OrcStruct struct : importedStructs) {
      exportMapper.invokeMap(NullWritable.get(), struct, exportCtx);
    }

    assertEquals(2, exportedRecords.size());
    assertRecordEquals(row1, exportedRecords.get(0));
    assertRecordEquals(row2, exportedRecords.get(1));
  }

  @Test
  public void testParquetAndOrcImportJobConfiguration() throws Exception {
    TableSchema schema = buildSchema();
    Configuration baseConf = new Configuration(false);
    schema.writeToConf(baseConf);

    ConnManager mockMgr = mock(ConnManager.class);
    when(mockMgr.getDriverClass()).thenReturn("org.h2.Driver");
    when(mockMgr.escapeTableName("events")).thenReturn("events");
    when(mockMgr.escapeColName("id")).thenReturn("id");
    when(mockMgr.getColumnNames("events")).thenReturn(new String[] { "id", "title" });
    when(mockMgr.escapeColName("title")).thenReturn("title");

    SqoopOptions parquetOpts = new SqoopOptions();
    parquetOpts.setConf(new Configuration(baseConf));
    parquetOpts.setConnectString("jdbc:h2:mem:test");
    parquetOpts.setFileLayout(SqoopOptions.FileLayout.ParquetFile);
    parquetOpts.setUseCompression(true);
    parquetOpts.setCompressionCodec("snappy");

    ImportJobContext parquetCtx = new ImportJobContext("events", null, parquetOpts,
        new Path("/tmp/sqoopx-parquet-out"));
    parquetCtx.setConnManager(mockMgr);

    Job parquetJob = Job.getInstance(new Configuration(baseConf));
    ParquetImportJob parquetImportJob = new ParquetImportJob(
        parquetOpts, DataDrivenDBInputFormat.class, parquetCtx) {
      void configureAll(Job j) throws Exception {
        configureInputFormat(j, "events", null, "id");
        configureOutputFormat(j, "events", null);
        configureMapper(j, "events", null);
      }
    };
    parquetImportJob.getClass().getDeclaredMethod("configureAll", Job.class)
        .invoke(parquetImportJob, parquetJob);

    assertEquals(DataDrivenDBInputFormat.class, parquetJob.getInputFormatClass());
    assertEquals(GenericSqoopRecord.class,
        new DBConfiguration(parquetJob.getConfiguration()).getInputClass());
    assertEquals(ExampleOutputFormat.class, parquetJob.getOutputFormatClass());
    assertEquals(ParquetImportMapper.class, parquetJob.getMapperClass());
    assertEquals(Void.class, parquetJob.getOutputKeyClass());
    assertEquals(Group.class, parquetJob.getOutputValueClass());
    assertNotNull(ExampleOutputFormat.getSchema(parquetJob));
    assertEquals(schema.toParquetMessageType(), ExampleOutputFormat.getSchema(parquetJob));

    SqoopOptions orcOpts = new SqoopOptions();
    orcOpts.setConf(new Configuration(baseConf));
    orcOpts.setConnectString("jdbc:h2:mem:test");
    orcOpts.setFileLayout(SqoopOptions.FileLayout.OrcFile);

    ImportJobContext orcCtx = new ImportJobContext("events", null, orcOpts,
        new Path("/tmp/sqoopx-orc-out"));
    orcCtx.setConnManager(mockMgr);

    Job orcJob = Job.getInstance(new Configuration(baseConf));
    OrcImportJob orcImportJob = new OrcImportJob(
        orcOpts, DataDrivenDBInputFormat.class, orcCtx) {
      void configureAll(Job j) throws Exception {
        configureInputFormat(j, "events", null, "id");
        configureOutputFormat(j, "events", null);
        configureMapper(j, "events", null);
      }
    };
    orcImportJob.getClass().getDeclaredMethod("configureAll", Job.class)
        .invoke(orcImportJob, orcJob);

    assertEquals(DataDrivenDBInputFormat.class, orcJob.getInputFormatClass());
    assertEquals(GenericSqoopRecord.class,
        new DBConfiguration(orcJob.getConfiguration()).getInputClass());
    assertEquals(OrcOutputFormat.class, orcJob.getOutputFormatClass());
    assertEquals(OrcImportMapper.class, orcJob.getMapperClass());
    assertEquals(NullWritable.class, orcJob.getOutputKeyClass());
    assertEquals(OrcStruct.class, orcJob.getOutputValueClass());
    assertEquals(schema.toOrcTypeDescription().toString(),
        orcJob.getConfiguration().get(OrcConf.MAPRED_OUTPUT_SCHEMA.getAttribute()));
  }

  @Test
  public void testParquetAndOrcExportJobConfiguration() throws Exception {
    TableSchema schema = buildSchema();
    Configuration baseConf = new Configuration(false);
    schema.writeToConf(baseConf);

    ConnManager mockMgr = mock(ConnManager.class);
    when(mockMgr.getDriverClass()).thenReturn("org.h2.Driver");
    when(mockMgr.escapeTableName("events")).thenReturn("events");
    when(mockMgr.escapeTableNameOnExport()).thenReturn(true);
    String[] cols = new String[] { "id", "title" };
    when(mockMgr.getColumnNames("events")).thenReturn(cols);
    when(mockMgr.escapeColNames(cols)).thenReturn(cols);

    SqoopOptions opts = new SqoopOptions();
    opts.setConf(new Configuration(baseConf));
    opts.setConnectString("jdbc:h2:mem:test");
    opts.setExportDir("/tmp/sqoopx-export-in");

    ExportJobContext exportCtx = new ExportJobContext("events", null, opts);
    exportCtx.setConnManager(mockMgr);

    Job parquetExportMrJob = Job.getInstance(new Configuration(baseConf));
    ParquetExportJob parquetExportJob = new ParquetExportJob(exportCtx) {
      void configureAll(Job j) throws Exception {
        configureInputFormat(j, "events", null, null);
        configureOutputFormat(j, "events", null);
        configureMapper(j, "events", null);
      }
    };
    parquetExportJob.getClass().getDeclaredMethod("configureAll", Job.class)
        .invoke(parquetExportJob, parquetExportMrJob);

    assertEquals(ExampleInputFormat.class, parquetExportMrJob.getInputFormatClass());
    assertEquals(ParquetExportMapper.class, parquetExportMrJob.getMapperClass());
    assertEquals(GenericSqoopRecord.class, parquetExportMrJob.getMapOutputKeyClass());
    assertEquals(NullWritable.class, parquetExportMrJob.getMapOutputValueClass());
    assertEquals(GenericSqoopRecord.class,
        new DBConfiguration(parquetExportMrJob.getConfiguration()).getInputClass());
    assertEquals(GenericSqoopRecord.class.getName(),
        parquetExportMrJob.getConfiguration().get(ExportJobBase.SQOOP_EXPORT_TABLE_CLASS_KEY));

    Job orcExportMrJob = Job.getInstance(new Configuration(baseConf));
    OrcExportJob orcExportJob = new OrcExportJob(exportCtx) {
      void configureAll(Job j) throws Exception {
        configureInputFormat(j, "events", null, null);
        configureOutputFormat(j, "events", null);
        configureMapper(j, "events", null);
      }
    };
    orcExportJob.getClass().getDeclaredMethod("configureAll", Job.class)
        .invoke(orcExportJob, orcExportMrJob);

    assertEquals(OrcInputFormat.class, orcExportMrJob.getInputFormatClass());
    assertEquals(OrcExportMapper.class, orcExportMrJob.getMapperClass());
    assertEquals(GenericSqoopRecord.class, orcExportMrJob.getMapOutputKeyClass());
    assertEquals(NullWritable.class, orcExportMrJob.getMapOutputValueClass());
    assertEquals(GenericSqoopRecord.class,
        new DBConfiguration(orcExportMrJob.getConfiguration()).getInputClass());
    assertEquals(GenericSqoopRecord.class.getName(),
        orcExportMrJob.getConfiguration().get(ExportJobBase.SQOOP_EXPORT_TABLE_CLASS_KEY));
  }
}
