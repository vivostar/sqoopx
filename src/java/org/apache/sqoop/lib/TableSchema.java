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

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInput;
import java.io.DataInputStream;
import java.io.DataOutput;
import java.io.DataOutputStream;
import java.io.IOException;
import java.sql.Types;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.io.Writable;
import org.apache.orc.TypeDescription;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.OriginalType;
import org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName;
import org.apache.parquet.schema.Types.MessageTypeBuilder;

/**
 * Serializable table/query schema descriptor shared between the Sqoop client
 * and MapReduce containers via Hadoop Configuration.
 *
 * Replaces runtime Java code generation (orm.ClassWriter) by capturing JDBC
 * column metadata and translating it to Hive/Spark-compatible Parquet and ORC
 * schemas.
 */
public class TableSchema implements Writable {

  /** Configuration key used to store Base64-encoded TableSchema. */
  public static final String CONF_TABLE_SCHEMA = "sqoopx.table.schema";

  /** Maximum decimal precision supported by Hive and Spark. */
  public static final int MAX_DECIMAL_PRECISION = 38;

  /** Default decimal precision when database metadata omits precision (e.g., Oracle NUMBER). */
  public static final int DEFAULT_DECIMAL_PRECISION = 38;

  /** Default decimal scale when database metadata omits precision/scale. */
  public static final int DEFAULT_DECIMAL_SCALE = 10;

  /**
   * Minimum number of bytes required to store an unscaled two's-complement
   * decimal value for a given Parquet precision (1..38).
   */
  private static final int[] MIN_BYTES_FOR_PRECISION = new int[MAX_DECIMAL_PRECISION + 1];

  static {
    for (int precision = 1; precision <= MAX_DECIMAL_PRECISION; precision++) {
      int numBytes = 1;
      while (Math.pow(2.0, 8 * numBytes - 1) < Math.pow(10.0, precision)) {
        numBytes++;
      }
      MIN_BYTES_FOR_PRECISION[precision] = numBytes;
    }
  }

  private String tableName;
  private final List<String> columnNames;
  private final List<Integer> sqlTypes;
  private final List<Integer> precisions;
  private final List<Integer> scales;
  private final List<String> dbTypeNames;

  private final Map<String, Integer> exactIndexMap;
  private final Map<String, Integer> lowerCaseIndexMap;

  public TableSchema() {
    this("");
  }

  public TableSchema(String tableName) {
    this.tableName = tableName != null ? tableName : "";
    this.columnNames = new ArrayList<String>();
    this.sqlTypes = new ArrayList<Integer>();
    this.precisions = new ArrayList<Integer>();
    this.scales = new ArrayList<Integer>();
    this.dbTypeNames = new ArrayList<String>();
    this.exactIndexMap = new HashMap<String, Integer>();
    this.lowerCaseIndexMap = new HashMap<String, Integer>();
  }

  public TableSchema(String tableName,
      List<String> columnNames,
      List<Integer> sqlTypes,
      List<Integer> precisions,
      List<Integer> scales,
      List<String> dbTypeNames) {
    this(tableName);
    if (columnNames == null || sqlTypes == null) {
      throw new IllegalArgumentException("columnNames and sqlTypes must not be null");
    }
    int count = columnNames.size();
    if (sqlTypes.size() != count) {
      throw new IllegalArgumentException(
          "Mismatched sizes: columnNames=" + count + ", sqlTypes=" + sqlTypes.size());
    }
    if (precisions != null && precisions.size() != count) {
      throw new IllegalArgumentException(
          "Mismatched sizes: columnNames=" + count + ", precisions=" + precisions.size());
    }
    if (scales != null && scales.size() != count) {
      throw new IllegalArgumentException(
          "Mismatched sizes: columnNames=" + count + ", scales=" + scales.size());
    }
    if (dbTypeNames != null && dbTypeNames.size() != count) {
      throw new IllegalArgumentException(
          "Mismatched sizes: columnNames=" + count + ", dbTypeNames=" + dbTypeNames.size());
    }
    for (int i = 0; i < count; i++) {
      int prec = precisions != null && precisions.get(i) != null ? precisions.get(i) : 0;
      int scl = scales != null && scales.get(i) != null ? scales.get(i) : 0;
      String dbType = dbTypeNames != null && dbTypeNames.get(i) != null ? dbTypeNames.get(i) : "";
      addColumn(columnNames.get(i), sqlTypes.get(i), prec, scl, dbType);
    }
  }

  public void addColumn(String name, int sqlType, int precision, int scale, String dbTypeName) {
    if (name == null || name.isEmpty()) {
      throw new IllegalArgumentException("Column name must not be null or empty");
    }
    int idx = this.columnNames.size();
    this.columnNames.add(name);
    this.sqlTypes.add(Integer.valueOf(sqlType));
    this.precisions.add(Integer.valueOf(precision));
    this.scales.add(Integer.valueOf(scale));
    this.dbTypeNames.add(dbTypeName != null ? dbTypeName : "");
    this.exactIndexMap.put(name, Integer.valueOf(idx));
    String lower = name.toLowerCase(Locale.ROOT);
    if (!this.lowerCaseIndexMap.containsKey(lower)) {
      this.lowerCaseIndexMap.put(lower, Integer.valueOf(idx));
    }
  }

  public String getTableName() {
    return tableName;
  }

  public void setTableName(String tableName) {
    this.tableName = tableName != null ? tableName : "";
  }

  public int getColumnCount() {
    return columnNames.size();
  }

  public List<String> getColumnNames() {
    return Collections.unmodifiableList(columnNames);
  }

  public String getColumnName(int index) {
    return columnNames.get(index);
  }

  public List<Integer> getSqlTypes() {
    return Collections.unmodifiableList(sqlTypes);
  }

  public int getSqlType(int index) {
    return sqlTypes.get(index).intValue();
  }

  public List<Integer> getPrecisions() {
    return Collections.unmodifiableList(precisions);
  }

  public int getPrecision(int index) {
    return precisions.get(index).intValue();
  }

  public List<Integer> getScales() {
    return Collections.unmodifiableList(scales);
  }

  public int getScale(int index) {
    return scales.get(index).intValue();
  }

  public List<String> getDbTypeNames() {
    return Collections.unmodifiableList(dbTypeNames);
  }

  public String getDbTypeName(int index) {
    return dbTypeNames.get(index);
  }

  /**
   * Look up a column index by name, checking exact match first and falling back
   * to case-insensitive match.
   *
   * @return 0-based column index, or -1 if not found.
   */
  public int getColumnIndex(String colName) {
    if (colName == null) {
      return -1;
    }
    Integer idx = exactIndexMap.get(colName);
    if (idx != null) {
      return idx.intValue();
    }
    idx = lowerCaseIndexMap.get(colName.toLowerCase(Locale.ROOT));
    return idx != null ? idx.intValue() : -1;
  }

  @Override
  public void write(DataOutput out) throws IOException {
    Text.writeString(out, tableName != null ? tableName : "");
    int count = columnNames.size();
    out.writeInt(count);
    for (int i = 0; i < count; i++) {
      Text.writeString(out, columnNames.get(i));
      out.writeInt(sqlTypes.get(i).intValue());
      out.writeInt(precisions.get(i).intValue());
      out.writeInt(scales.get(i).intValue());
      Text.writeString(out, dbTypeNames.get(i));
    }
  }

  @Override
  public void readFields(DataInput in) throws IOException {
    this.tableName = Text.readString(in);
    this.columnNames.clear();
    this.sqlTypes.clear();
    this.precisions.clear();
    this.scales.clear();
    this.dbTypeNames.clear();
    this.exactIndexMap.clear();
    this.lowerCaseIndexMap.clear();

    int count = in.readInt();
    for (int i = 0; i < count; i++) {
      String name = Text.readString(in);
      int sqlType = in.readInt();
      int precision = in.readInt();
      int scale = in.readInt();
      String dbTypeName = Text.readString(in);
      addColumn(name, sqlType, precision, scale, dbTypeName);
    }
  }

  /**
   * Serialize this TableSchema into a Base64 string using Hadoop Writable encoding.
   */
  public String toBase64() throws IOException {
    return toBase64(this);
  }

  /**
   * Serialize a TableSchema into a Base64 string using Hadoop Writable encoding
   * with zero external dependencies.
   */
  public static String toBase64(TableSchema schema) throws IOException {
    if (schema == null) {
      throw new IllegalArgumentException("TableSchema must not be null");
    }
    ByteArrayOutputStream baos = new ByteArrayOutputStream();
    DataOutputStream dos = new DataOutputStream(baos);
    try {
      schema.write(dos);
      dos.flush();
    } finally {
      dos.close();
    }
    return Base64.getEncoder().encodeToString(baos.toByteArray());
  }

  /**
   * Deserialize a TableSchema from a Base64 string produced by {@link #toBase64()}.
   */
  public static TableSchema fromBase64(String base64) throws IOException {
    if (base64 == null || base64.isEmpty()) {
      throw new IllegalArgumentException("Base64 schema string must not be null or empty");
    }
    byte[] raw;
    try {
      raw = Base64.getDecoder().decode(base64);
    } catch (IllegalArgumentException e) {
      throw new IOException("Invalid Base64-encoded TableSchema", e);
    }
    TableSchema schema = new TableSchema();
    DataInputStream dis = new DataInputStream(new ByteArrayInputStream(raw));
    try {
      schema.readFields(dis);
    } finally {
      dis.close();
    }
    return schema;
  }

  /**
   * Write this TableSchema into Hadoop Configuration under {@link #CONF_TABLE_SCHEMA}.
   */
  public void writeToConf(Configuration conf) throws IOException {
    if (conf == null) {
      throw new IllegalArgumentException("Configuration must not be null");
    }
    conf.set(CONF_TABLE_SCHEMA, toBase64());
  }

  /**
   * Load TableSchema from Hadoop Configuration under {@link #CONF_TABLE_SCHEMA}.
   *
   * @return deserialized TableSchema, or null if property is not set.
   */
  public static TableSchema fromConf(Configuration conf) throws IOException {
    if (conf == null) {
      return null;
    }
    String encoded = conf.get(CONF_TABLE_SCHEMA);
    if (encoded == null || encoded.isEmpty()) {
      return null;
    }
    return fromBase64(encoded);
  }

  /**
   * Normalize JDBC decimal precision and scale into valid Hive/Spark bounds
   * (1 <= precision <= 38, 0 <= scale <= precision).
   *
   * Handles database-specific metadata edge cases such as Oracle bare NUMBER
   * (precision=0, scale=-127) and PostgreSQL/GaussDB bare NUMERIC (precision=0
   * or precision=131089).
   *
   * @return two-element array {precision, scale}
   */
  public static int[] normalizeDecimalPrecisionScale(int precision, int scale) {
    int normalizedPrecision = precision;
    int normalizedScale = scale;

    if (normalizedPrecision <= 0) {
      normalizedPrecision = DEFAULT_DECIMAL_PRECISION;
      if (normalizedScale < 0 || normalizedScale > normalizedPrecision) {
        normalizedScale = DEFAULT_DECIMAL_SCALE;
      } else if (normalizedScale == 0) {
        // Bare NUMERIC/NUMBER without explicit precision/scale can hold fractional digits.
        normalizedScale = DEFAULT_DECIMAL_SCALE;
      }
    } else if (normalizedPrecision > MAX_DECIMAL_PRECISION) {
      normalizedPrecision = MAX_DECIMAL_PRECISION;
      if (normalizedScale < 0) {
        normalizedScale = DEFAULT_DECIMAL_SCALE;
      } else if (normalizedScale > normalizedPrecision) {
        normalizedScale = normalizedPrecision;
      }
    } else {
      if (normalizedScale < 0) {
        normalizedScale = 0;
      } else if (normalizedScale > normalizedPrecision) {
        normalizedScale = normalizedPrecision;
      }
    }

    return new int[] { normalizedPrecision, normalizedScale };
  }

  /**
   * Return the minimum fixed byte array length required by Parquet to store a
   * DECIMAL value of the specified precision (1..38).
   */
  public static int minBytesForPrecision(int precision) {
    if (precision < 1 || precision > MAX_DECIMAL_PRECISION) {
      throw new IllegalArgumentException(
          "Decimal precision out of range [1, " + MAX_DECIMAL_PRECISION + "]: " + precision);
    }
    return MIN_BYTES_FOR_PRECISION[precision];
  }

  /**
   * Build a Hive/Spark-compatible Parquet {@link MessageType} for this table.
   *
   * All columns are emitted as OPTIONAL to preserve database nullability.
   * DECIMAL uses FIXED_LEN_BYTE_ARRAY with OriginalType.DECIMAL for broad
   * Hive 1/2/3 and Spark 2/3 compatibility. TIMESTAMP uses INT96 (NanoTime)
   * to preserve nanosecond precision and match Hive/Spark default Parquet layout.
   */
  public MessageType toParquetMessageType() {
    MessageTypeBuilder builder = org.apache.parquet.schema.Types.buildMessage();

    for (int i = 0; i < columnNames.size(); i++) {
      String colName = columnNames.get(i);
      int sqlType = sqlTypes.get(i).intValue();
      int precision = precisions.get(i).intValue();
      int scale = scales.get(i).intValue();

      switch (sqlType) {
        case Types.BIT:
        case Types.BOOLEAN:
          builder.optional(PrimitiveTypeName.BOOLEAN).named(colName);
          break;

        case Types.TINYINT:
          builder.optional(PrimitiveTypeName.INT32)
              .as(OriginalType.INT_8)
              .named(colName);
          break;

        case Types.SMALLINT:
          builder.optional(PrimitiveTypeName.INT32)
              .as(OriginalType.INT_16)
              .named(colName);
          break;

        case Types.INTEGER:
          builder.optional(PrimitiveTypeName.INT32).named(colName);
          break;

        case Types.BIGINT:
          builder.optional(PrimitiveTypeName.INT64).named(colName);
          break;

        case Types.REAL:
          builder.optional(PrimitiveTypeName.FLOAT).named(colName);
          break;

        case Types.FLOAT:
        case Types.DOUBLE:
          builder.optional(PrimitiveTypeName.DOUBLE).named(colName);
          break;

        case Types.DECIMAL:
        case Types.NUMERIC: {
          int[] ps = normalizeDecimalPrecisionScale(precision, scale);
          int p = ps[0];
          int s = ps[1];
          int byteLen = minBytesForPrecision(p);
          builder.optional(PrimitiveTypeName.FIXED_LEN_BYTE_ARRAY)
              .length(byteLen)
              .as(OriginalType.DECIMAL)
              .precision(p)
              .scale(s)
              .named(colName);
          break;
        }

        case Types.DATE:
          builder.optional(PrimitiveTypeName.INT32)
              .as(OriginalType.DATE)
              .named(colName);
          break;

        case Types.TIMESTAMP:
        case Types.TIMESTAMP_WITH_TIMEZONE:
          builder.optional(PrimitiveTypeName.INT96).named(colName);
          break;

        case Types.BINARY:
        case Types.VARBINARY:
        case Types.LONGVARBINARY:
        case Types.BLOB:
          builder.optional(PrimitiveTypeName.BINARY).named(colName);
          break;

        case Types.TIME:
        case Types.TIME_WITH_TIMEZONE:
        case Types.CHAR:
        case Types.VARCHAR:
        case Types.LONGVARCHAR:
        case Types.NCHAR:
        case Types.NVARCHAR:
        case Types.LONGNVARCHAR:
        case Types.CLOB:
        case Types.NCLOB:
        case Types.SQLXML:
        case Types.ROWID:
        default:
          builder.optional(PrimitiveTypeName.BINARY)
              .as(OriginalType.UTF8)
              .named(colName);
          break;
      }
    }

    return builder.named(sanitizeParquetRootName(tableName));
  }

  /**
   * Build a Hive/Spark-compatible ORC {@link TypeDescription} (struct) for this table.
   *
   * All ORC struct fields are nullable by default. DECIMAL precision/scale is
   * normalized to Hive/Spark bounds (1..38) and applied in scale-then-precision
   * order to satisfy ORC TypeDescription invariants.
   */
  public TypeDescription toOrcTypeDescription() {
    TypeDescription struct = TypeDescription.createStruct();

    for (int i = 0; i < columnNames.size(); i++) {
      String colName = columnNames.get(i);
      int sqlType = sqlTypes.get(i).intValue();
      int precision = precisions.get(i).intValue();
      int scale = scales.get(i).intValue();

      TypeDescription colType;
      switch (sqlType) {
        case Types.BIT:
        case Types.BOOLEAN:
          colType = TypeDescription.createBoolean();
          break;

        case Types.TINYINT:
          colType = TypeDescription.createByte();
          break;

        case Types.SMALLINT:
          colType = TypeDescription.createShort();
          break;

        case Types.INTEGER:
          colType = TypeDescription.createInt();
          break;

        case Types.BIGINT:
          colType = TypeDescription.createLong();
          break;

        case Types.REAL:
          colType = TypeDescription.createFloat();
          break;

        case Types.FLOAT:
        case Types.DOUBLE:
          colType = TypeDescription.createDouble();
          break;

        case Types.DECIMAL:
        case Types.NUMERIC: {
          int[] ps = normalizeDecimalPrecisionScale(precision, scale);
          // Apply scale before precision: createDecimal() starts at (38, 10),
          // so setting scale first guarantees scale <= precision at every step.
          colType = TypeDescription.createDecimal()
              .withScale(ps[1])
              .withPrecision(ps[0]);
          break;
        }

        case Types.DATE:
          colType = TypeDescription.createDate();
          break;

        case Types.TIMESTAMP:
        case Types.TIMESTAMP_WITH_TIMEZONE:
          colType = TypeDescription.createTimestamp();
          break;

        case Types.BINARY:
        case Types.VARBINARY:
        case Types.LONGVARBINARY:
        case Types.BLOB:
          colType = TypeDescription.createBinary();
          break;

        case Types.TIME:
        case Types.TIME_WITH_TIMEZONE:
        case Types.CHAR:
        case Types.VARCHAR:
        case Types.LONGVARCHAR:
        case Types.NCHAR:
        case Types.NVARCHAR:
        case Types.LONGNVARCHAR:
        case Types.CLOB:
        case Types.NCLOB:
        case Types.SQLXML:
        case Types.ROWID:
        default:
          colType = TypeDescription.createString();
          break;
      }

      struct.addField(colName, colType);
    }

    return struct;
  }

  private static String sanitizeParquetRootName(String rawName) {
    if (rawName == null || rawName.trim().isEmpty()) {
      return "sqoop_record";
    }
    String trimmed = rawName.trim();
    StringBuilder sb = new StringBuilder(trimmed.length());
    for (int i = 0; i < trimmed.length(); i++) {
      char c = trimmed.charAt(i);
      if ((c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z')
          || (c >= '0' && c <= '9') || c == '_') {
        sb.append(c);
      } else {
        sb.append('_');
      }
    }
    if (sb.length() == 0) {
      return "sqoop_record";
    }
    char first = sb.charAt(0);
    if (first >= '0' && first <= '9') {
      sb.insert(0, '_');
    }
    return sb.toString();
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) {
      return true;
    }
    if (!(o instanceof TableSchema)) {
      return false;
    }
    TableSchema that = (TableSchema) o;
    return tableName.equals(that.tableName)
        && columnNames.equals(that.columnNames)
        && sqlTypes.equals(that.sqlTypes)
        && precisions.equals(that.precisions)
        && scales.equals(that.scales)
        && dbTypeNames.equals(that.dbTypeNames);
  }

  @Override
  public int hashCode() {
    int result = tableName.hashCode();
    result = 31 * result + columnNames.hashCode();
    result = 31 * result + sqlTypes.hashCode();
    result = 31 * result + precisions.hashCode();
    result = 31 * result + scales.hashCode();
    result = 31 * result + dbTypeNames.hashCode();
    return result;
  }

  @Override
  public String toString() {
    StringBuilder sb = new StringBuilder();
    sb.append("TableSchema{tableName='").append(tableName).append("', columns=[");
    for (int i = 0; i < columnNames.size(); i++) {
      if (i > 0) {
        sb.append(", ");
      }
      sb.append(columnNames.get(i))
          .append("(sqlType=").append(sqlTypes.get(i))
          .append(", precision=").append(precisions.get(i))
          .append(", scale=").append(scales.get(i))
          .append(", dbType=").append(dbTypeNames.get(i))
          .append(")");
    }
    sb.append("]}");
    return sb.toString();
  }
}
