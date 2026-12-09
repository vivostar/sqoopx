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

package org.apache.sqoop.lib;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.math.BigDecimal;
import java.sql.Connection;
import java.sql.Date;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.Statement;
import java.sql.Time;
import java.sql.Timestamp;
import java.sql.Types;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.util.ReflectionUtils;
import org.apache.orc.TypeDescription;
import org.apache.orc.mapred.OrcStruct;
import org.apache.parquet.example.data.Group;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.OriginalType;
import org.apache.parquet.schema.PrimitiveType;
import org.apache.parquet.schema.Type;
import org.apache.sqoop.SqoopOptions;
import org.apache.sqoop.tool.CodeGenTool;
import org.junit.Test;
import org.mockito.Mockito;

import com.cloudera.sqoop.manager.ConnManager;

/**
 * Unit tests for TableSchema, GenericSqoopRecord, SqoopOptions FileLayout,
 * and zero-codegen CodeGenTool.generateORM().
 */
public class TestGenericSqoopRecord {

  private TableSchema buildSampleSchema() {
    TableSchema schema = new TableSchema("orders_table");
    schema.addColumn("id", Types.BIGINT, 19, 0, "BIGINT");
    schema.addColumn("flag", Types.BOOLEAN, 1, 0, "BOOLEAN");
    schema.addColumn("tiny_val", Types.TINYINT, 3, 0, "TINYINT");
    schema.addColumn("small_val", Types.SMALLINT, 5, 0, "SMALLINT");
    schema.addColumn("int_val", Types.INTEGER, 10, 0, "INTEGER");
    schema.addColumn("float_val", Types.REAL, 7, 0, "REAL");
    schema.addColumn("double_val", Types.DOUBLE, 15, 0, "DOUBLE");
    schema.addColumn("amount", Types.DECIMAL, 12, 4, "DECIMAL");
    schema.addColumn("oracle_num", Types.NUMERIC, 0, -127, "NUMBER");
    schema.addColumn("small_dec", Types.DECIMAL, 5, 2, "DECIMAL");
    schema.addColumn("order_date", Types.DATE, 10, 0, "DATE");
    schema.addColumn("order_time", Types.TIME, 8, 0, "TIME");
    schema.addColumn("created_ts", Types.TIMESTAMP, 26, 6, "TIMESTAMP");
    schema.addColumn("payload", Types.VARBINARY, 64, 0, "VARBINARY");
    schema.addColumn("note", Types.VARCHAR, 255, 0, "VARCHAR");
    return schema;
  }

  @Test
  public void testTableSchemaBase64AndConfRoundTrip() throws Exception {
    TableSchema original = buildSampleSchema();
    String encoded = TableSchema.toBase64(original);
    assertNotNull(encoded);
    assertTrue(encoded.length() > 0);

    TableSchema decoded = TableSchema.fromBase64(encoded);
    assertEquals(original, decoded);

    Configuration conf = new Configuration(false);
    original.writeToConf(conf);
    TableSchema fromConf = TableSchema.fromConf(conf);
    assertEquals(original, fromConf);
  }

  @Test
  public void testParquetAndOrcSchemaMapping() {
    TableSchema schema = buildSampleSchema();

    MessageType parquet = schema.toParquetMessageType();
    assertEquals("orders_table", parquet.getName());
    assertEquals(schema.getColumnCount(), parquet.getFieldCount());
    for (int i = 0; i < parquet.getFieldCount(); i++) {
      assertEquals(Type.Repetition.OPTIONAL, parquet.getType(i).getRepetition());
    }

    PrimitiveType amountType = parquet.getType("amount").asPrimitiveType();
    assertEquals(PrimitiveType.PrimitiveTypeName.FIXED_LEN_BYTE_ARRAY,
        amountType.getPrimitiveTypeName());
    assertEquals(OriginalType.DECIMAL, amountType.getOriginalType());
    assertEquals(12, amountType.getDecimalMetadata().getPrecision());
    assertEquals(4, amountType.getDecimalMetadata().getScale());

    PrimitiveType oracleNumType = parquet.getType("oracle_num").asPrimitiveType();
    assertEquals(OriginalType.DECIMAL, oracleNumType.getOriginalType());
    assertEquals(38, oracleNumType.getDecimalMetadata().getPrecision());
    assertEquals(10, oracleNumType.getDecimalMetadata().getScale());
    assertEquals(16, oracleNumType.getTypeLength());

    PrimitiveType tsType = parquet.getType("created_ts").asPrimitiveType();
    assertEquals(PrimitiveType.PrimitiveTypeName.INT96, tsType.getPrimitiveTypeName());

    PrimitiveType dateType = parquet.getType("order_date").asPrimitiveType();
    assertEquals(PrimitiveType.PrimitiveTypeName.INT32, dateType.getPrimitiveTypeName());
    assertEquals(OriginalType.DATE, dateType.getOriginalType());

    TypeDescription orc = schema.toOrcTypeDescription();
    assertEquals(TypeDescription.Category.STRUCT, orc.getCategory());
    assertEquals(schema.getColumnCount(), orc.getChildren().size());

    TypeDescription orcSmallDec = orc.getChildren().get(schema.getColumnIndex("small_dec"));
    assertEquals(TypeDescription.Category.DECIMAL, orcSmallDec.getCategory());
    assertEquals(5, orcSmallDec.getPrecision());
    assertEquals(2, orcSmallDec.getScale());

    TypeDescription orcOracleNum = orc.getChildren().get(schema.getColumnIndex("oracle_num"));
    assertEquals(38, orcOracleNum.getPrecision());
    assertEquals(10, orcOracleNum.getScale());

    TypeDescription orcTs = orc.getChildren().get(schema.getColumnIndex("created_ts"));
    assertEquals(TypeDescription.Category.TIMESTAMP, orcTs.getCategory());
  }

  @Test
  public void testParquetAndOrcRoundTripWithNullsNegativesAndPreEpochTimestamp() throws Exception {
    TableSchema schema = buildSampleSchema();
    Configuration conf = new Configuration(false);
    schema.writeToConf(conf);

    // Verify Hadoop ReflectionUtils + Configurable auto-hydration
    GenericSqoopRecord rec = ReflectionUtils.newInstance(GenericSqoopRecord.class, conf);
    assertEquals(schema, rec.getSchema());

    Timestamp preEpochTs = new Timestamp(-500L);
    preEpochTs.setNanos(500123456);

    rec.setField("id", Long.valueOf(9001L));
    rec.setField("flag", Boolean.TRUE);
    rec.setField("tiny_val", Integer.valueOf(42));
    rec.setField("small_val", Integer.valueOf(-1200));
    rec.setField("int_val", Integer.valueOf(123456));
    rec.setField("float_val", Float.valueOf(3.25f));
    rec.setField("double_val", Double.valueOf(99.875d));
    rec.setField("amount", new BigDecimal("-123456.7891"));
    rec.setField("oracle_num", new BigDecimal("98765432101234.5678901234"));
    rec.setField("small_dec", new BigDecimal("-12.34"));
    rec.setField("order_date", Date.valueOf("2024-06-15"));
    rec.setField("order_time", Time.valueOf("13:45:59"));
    rec.setField("created_ts", preEpochTs);
    rec.setField("payload", new byte[] { 0x01, (byte) 0xFE, 0x7F });
    rec.setField("note", null);

    // Parquet round-trip
    Group group = rec.toParquetGroup();
    GenericSqoopRecord fromParquet = GenericSqoopRecord.fromParquetGroup(group, schema);
    assertEquals(rec.getValue(0), fromParquet.getValue(0));
    assertEquals(rec.getValue(1), fromParquet.getValue(1));
    assertEquals(rec.getValue(2), fromParquet.getValue(2));
    assertEquals(rec.getValue(3), fromParquet.getValue(3));
    assertEquals(rec.getValue(4), fromParquet.getValue(4));
    assertEquals(rec.getValue(5), fromParquet.getValue(5));
    assertEquals(rec.getValue(6), fromParquet.getValue(6));
    assertEquals(0, ((BigDecimal) rec.getValue(7)).compareTo((BigDecimal) fromParquet.getValue(7)));
    assertEquals(0, ((BigDecimal) rec.getValue(8)).compareTo((BigDecimal) fromParquet.getValue(8)));
    assertEquals(0, ((BigDecimal) rec.getValue(9)).compareTo((BigDecimal) fromParquet.getValue(9)));
    assertEquals(rec.getValue(10), fromParquet.getValue(10));
    assertEquals(rec.getValue(11), fromParquet.getValue(11));
    assertEquals(preEpochTs, fromParquet.getValue(12));
    assertEquals(500123456, ((Timestamp) fromParquet.getValue(12)).getNanos());
    assertArrayEquals((byte[]) rec.getValue(13), (byte[]) fromParquet.getValue(13));
    assertNull(fromParquet.getValue(14));

    // ORC round-trip
    OrcStruct orcStruct = rec.toOrcStruct();
    GenericSqoopRecord fromOrc = GenericSqoopRecord.fromOrcStruct(orcStruct, schema);
    assertEquals(rec.getValue(0), fromOrc.getValue(0));
    assertEquals(rec.getValue(1), fromOrc.getValue(1));
    assertEquals(rec.getValue(2), fromOrc.getValue(2));
    assertEquals(rec.getValue(3), fromOrc.getValue(3));
    assertEquals(rec.getValue(4), fromOrc.getValue(4));
    assertEquals(rec.getValue(5), fromOrc.getValue(5));
    assertEquals(rec.getValue(6), fromOrc.getValue(6));
    assertEquals(0, ((BigDecimal) rec.getValue(7)).compareTo((BigDecimal) fromOrc.getValue(7)));
    assertEquals(0, ((BigDecimal) rec.getValue(8)).compareTo((BigDecimal) fromOrc.getValue(8)));
    assertEquals(0, ((BigDecimal) rec.getValue(9)).compareTo((BigDecimal) fromOrc.getValue(9)));
    assertEquals(rec.getValue(10), fromOrc.getValue(10));
    assertEquals(rec.getValue(11), fromOrc.getValue(11));
    assertEquals(preEpochTs, fromOrc.getValue(12));
    assertEquals(500123456, ((Timestamp) fromOrc.getValue(12)).getNanos());
    assertArrayEquals((byte[]) rec.getValue(13), (byte[]) fromOrc.getValue(13));
    assertNull(fromOrc.getValue(14));

    // Writable round-trip
    ByteArrayOutputStream baos = new ByteArrayOutputStream();
    DataOutputStream dos = new DataOutputStream(baos);
    rec.write(dos);
    dos.close();

    GenericSqoopRecord fromWritable = new GenericSqoopRecord(schema);
    DataInputStream dis = new DataInputStream(new ByteArrayInputStream(baos.toByteArray()));
    fromWritable.readFields(dis);
    dis.close();
    assertEquals(rec, fromWritable);

    // Deep clone isolation (required by AsyncSqlRecordWriter buffering)
    GenericSqoopRecord cloned = (GenericSqoopRecord) rec.clone();
    rec.setField("id", Long.valueOf(1L));
    ((byte[]) rec.getValue(13))[0] = 0x55;
    assertEquals(Long.valueOf(9001L), cloned.getValue(0));
    assertEquals((byte) 0x01, ((byte[]) cloned.getValue(13))[0]);
  }

  @Test
  public void testJdbcReadAndMultiRowPreparedStatementWriteWithOffset() throws Exception {
    TableSchema schema = new TableSchema("jdbc_items");
    schema.addColumn("id", Types.INTEGER, 10, 0, "INT");
    schema.addColumn("name", Types.VARCHAR, 64, 0, "VARCHAR");
    schema.addColumn("price", Types.DECIMAL, 10, 2, "DECIMAL");
    schema.addColumn("raw_data", Types.VARBINARY, 32, 0, "VARBINARY");

    Connection conn = DriverManager.getConnection("jdbc:h2:mem:sqoopx_generic_test;DB_CLOSE_DELAY=-1");
    try {
      Statement st = conn.createStatement();
      st.execute("DROP TABLE IF EXISTS jdbc_items");
      st.execute("CREATE TABLE jdbc_items (id INT, name VARCHAR(64), price DECIMAL(10, 2), raw_data VARBINARY(32))");
      st.close();

      GenericSqoopRecord r1 = new GenericSqoopRecord(schema);
      r1.setField("id", Integer.valueOf(1));
      r1.setField("name", "alpha");
      r1.setField("price", new BigDecimal("19.95"));
      r1.setField("raw_data", new byte[] { 10, 20 });

      GenericSqoopRecord r2 = new GenericSqoopRecord(schema);
      r2.setField("id", Integer.valueOf(2));
      r2.setField("name", null);
      r2.setField("price", new BigDecimal("-5.50"));
      r2.setField("raw_data", null);

      PreparedStatement ps = conn.prepareStatement(
          "INSERT INTO jdbc_items (id, name, price, raw_data) VALUES (?, ?, ?, ?), (?, ?, ?, ?)");
      int offset = 0;
      offset += r1.write(ps, offset);
      assertEquals(4, offset);
      offset += r2.write(ps, offset);
      assertEquals(8, offset);
      ps.executeUpdate();
      ps.close();

      Statement querySt = conn.createStatement();
      ResultSet rs = querySt.executeQuery(
          "SELECT id, name, price, raw_data FROM jdbc_items ORDER BY id");

      assertTrue(rs.next());
      GenericSqoopRecord read1 = new GenericSqoopRecord(schema);
      read1.readFields(rs);
      assertEquals(Integer.valueOf(1), read1.getValue(0));
      assertEquals("alpha", read1.getValue(1));
      assertEquals(0, new BigDecimal("19.95").compareTo((BigDecimal) read1.getValue(2)));
      assertArrayEquals(new byte[] { 10, 20 }, (byte[]) read1.getValue(3));

      assertTrue(rs.next());
      GenericSqoopRecord read2 = new GenericSqoopRecord(schema);
      read2.readFields(rs);
      assertEquals(Integer.valueOf(2), read2.getValue(0));
      assertNull(read2.getValue(1));
      assertEquals(0, new BigDecimal("-5.50").compareTo((BigDecimal) read2.getValue(2)));
      assertNull(read2.getValue(3));

      rs.close();
      querySt.close();
    } finally {
      conn.close();
    }
  }

  @Test
  public void testSqoopOptionsFileLayoutAndLegacyFields() {
    com.cloudera.sqoop.SqoopOptions opts = new com.cloudera.sqoop.SqoopOptions();
    assertEquals(SqoopOptions.FileLayout.ParquetFile, opts.getFileLayout());
    opts.setFileLayout(SqoopOptions.FileLayout.OrcFile);
    assertEquals(SqoopOptions.FileLayout.OrcFile, opts.getFileLayout());
    assertEquals(2, SqoopOptions.FileLayout.values().length);

    opts.setJarOutputDir("/tmp/custom-bin");
    opts.setCodeOutputDir("/tmp/custom-src");
    opts.setClassName("LegacyRecordClass");
    assertTrue(opts.getJarOutputDir().startsWith("/tmp/custom-bin"));
    assertTrue(opts.getCodeOutputDir().startsWith("/tmp/custom-src"));
    assertEquals("LegacyRecordClass", opts.getClassName());
  }

  @Test
  public void testCodeGenToolGenerateORMResolvesSchemaIntoConf() throws Exception {
    ConnManager mockMgr = Mockito.mock(ConnManager.class);
    Mockito.when(mockMgr.getColumnNames("USERS")).thenReturn(new String[] { "id", "balance" });

    Map<String, List<Integer>> colInfo = new HashMap<String, List<Integer>>();
    colInfo.put("ID", Arrays.asList(Types.BIGINT, 19, 0));
    colInfo.put("BALANCE", Arrays.asList(Types.DECIMAL, 18, 2));
    Mockito.when(mockMgr.getColumnInfo("USERS", null)).thenReturn(colInfo);

    Map<String, String> colTypeNames = new HashMap<String, String>();
    colTypeNames.put("ID", "INT8");
    colTypeNames.put("BALANCE", "NUMERIC");
    Mockito.when(mockMgr.getColumnTypeNames("USERS", null)).thenReturn(colTypeNames);

    com.cloudera.sqoop.SqoopOptions opts = new com.cloudera.sqoop.SqoopOptions();
    opts.setConf(new Configuration(false));
    opts.setTableName("USERS");

    CodeGenTool tool = new CodeGenTool();
    tool.setManager(mockMgr);

    String jar = tool.generateORM(opts, "USERS");
    assertNull(jar);

    TableSchema loaded = TableSchema.fromConf(opts.getConf());
    assertNotNull(loaded);
    assertEquals("USERS", loaded.getTableName());
    assertEquals(2, loaded.getColumnCount());
    assertEquals("id", loaded.getColumnName(0));
    assertEquals(Types.BIGINT, loaded.getSqlType(0));
    assertEquals("INT8", loaded.getDbTypeName(0));
    assertEquals("balance", loaded.getColumnName(1));
    assertEquals(Types.DECIMAL, loaded.getSqlType(1));
    assertEquals(18, loaded.getPrecision(1));
    assertEquals(2, loaded.getScale(1));
    assertEquals("NUMERIC", loaded.getDbTypeName(1));
  }

  @Test
  public void testCodeGenToolGenerateORMForFreeFormQuery() throws Exception {
    String sql = "SELECT id, total FROM sales WHERE $CONDITIONS";
    ConnManager mockMgr = Mockito.mock(ConnManager.class);
    Mockito.when(mockMgr.getColumnNamesForQuery(sql)).thenReturn(new String[] { "id", "total" });

    Map<String, List<Integer>> colInfo = new HashMap<String, List<Integer>>();
    colInfo.put("id", Arrays.asList(Types.INTEGER, 10, 0));
    colInfo.put("total", Arrays.asList(Types.DOUBLE, 15, 0));
    Mockito.when(mockMgr.getColumnInfo(null, sql)).thenReturn(colInfo);
    Mockito.when(mockMgr.getColumnTypeNames(null, sql)).thenReturn(null);

    com.cloudera.sqoop.SqoopOptions opts = new com.cloudera.sqoop.SqoopOptions();
    opts.setConf(new Configuration(false));
    opts.setSqlQuery(sql);

    CodeGenTool tool = new CodeGenTool();
    tool.setManager(mockMgr);

    String jar = tool.generateORM(opts, null);
    assertNull(jar);

    TableSchema loaded = TableSchema.fromConf(opts.getConf());
    assertNotNull(loaded);
    assertEquals("query_result", loaded.getTableName());
    assertEquals(2, loaded.getColumnCount());
    assertEquals("id", loaded.getColumnName(0));
    assertEquals(Types.INTEGER, loaded.getSqlType(0));
    assertEquals("total", loaded.getColumnName(1));
    assertEquals(Types.DOUBLE, loaded.getSqlType(1));
  }
}
