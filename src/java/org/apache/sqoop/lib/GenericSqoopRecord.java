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

import java.io.DataInput;
import java.io.DataOutput;
import java.io.IOException;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.math.RoundingMode;
import java.nio.ByteBuffer;
import java.nio.CharBuffer;
import java.sql.Date;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.sql.Time;
import java.sql.Timestamp;
import java.sql.Types;
import java.time.LocalDate;
import java.util.Arrays;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;

import org.apache.hadoop.conf.Configurable;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hive.common.type.HiveDecimal;
import org.apache.hadoop.hive.serde2.io.DateWritable;
import org.apache.hadoop.hive.serde2.io.HiveDecimalWritable;
import org.apache.hadoop.io.BooleanWritable;
import org.apache.hadoop.io.ByteWritable;
import org.apache.hadoop.io.BytesWritable;
import org.apache.hadoop.io.DoubleWritable;
import org.apache.hadoop.io.FloatWritable;
import org.apache.hadoop.io.IntWritable;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.ShortWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.io.WritableComparable;
import org.apache.orc.TypeDescription;
import org.apache.orc.mapred.OrcStruct;
import org.apache.orc.mapred.OrcTimestamp;
import org.apache.parquet.example.data.Group;
import org.apache.parquet.example.data.simple.NanoTime;
import org.apache.parquet.example.data.simple.SimpleGroup;
import org.apache.parquet.io.api.Binary;
import org.apache.parquet.schema.DecimalMetadata;
import org.apache.parquet.schema.GroupType;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.OriginalType;
import org.apache.parquet.schema.PrimitiveType;
import org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName;

/**
 * Schema-driven generic row carrier that replaces dynamically generated ORM
 * SqoopRecord subclasses.
 *
 * Extends {@link com.cloudera.sqoop.lib.SqoopRecord} (which itself extends
 * {@link org.apache.sqoop.lib.SqoopRecord}) and implements {@link Configurable}
 * so Hadoop's ReflectionUtils automatically hydrates {@link TableSchema} from
 * Configuration in MapReduce containers, allowing direct reuse of
 * DataDrivenDBRecordReader and AsyncSqlRecordWriter.
 */
public class GenericSqoopRecord extends com.cloudera.sqoop.lib.SqoopRecord
    implements Configurable {

  private static final int CLASS_FORMAT_VERSION = 3;

  /** Julian day number corresponding to 1970-01-01 (Unix epoch). */
  private static final long JULIAN_EPOCH_OFFSET_DAYS = 2440588L;
  private static final long SECONDS_PER_DAY = 86400L;
  private static final long NANOS_PER_SECOND = 1000000000L;
  private static final long MICROS_PER_SECOND = 1000000L;

  // Type tags for self-describing Writable serialization
  private static final byte TAG_NULL = 0;
  private static final byte TAG_BOOLEAN = 1;
  private static final byte TAG_BYTE = 2;
  private static final byte TAG_SHORT = 3;
  private static final byte TAG_INT = 4;
  private static final byte TAG_LONG = 5;
  private static final byte TAG_FLOAT = 6;
  private static final byte TAG_DOUBLE = 7;
  private static final byte TAG_STRING = 8;
  private static final byte TAG_BIGDECIMAL = 9;
  private static final byte TAG_DATE = 10;
  private static final byte TAG_TIME = 11;
  private static final byte TAG_TIMESTAMP = 12;
  private static final byte TAG_BYTES = 13;

  private Configuration conf;
  private TableSchema schema;
  private Object[] values;
  private transient com.cloudera.sqoop.lib.RecordParser parser;

  public GenericSqoopRecord() {
    this.values = new Object[0];
  }

  public GenericSqoopRecord(TableSchema schema) {
    setSchema(schema);
  }

  @Override
  public void setConf(Configuration conf) {
    this.conf = conf;
    if (conf != null) {
      try {
        TableSchema loaded = TableSchema.fromConf(conf);
        if (loaded != null) {
          setSchema(loaded);
        }
      } catch (IOException e) {
        throw new RuntimeException(
            "Failed to deserialize TableSchema from Hadoop Configuration", e);
      }
    }
  }

  @Override
  public Configuration getConf() {
    return this.conf;
  }

  public TableSchema getSchema() {
    return this.schema;
  }

  public void setSchema(TableSchema schema) {
    if (schema == null) {
      throw new IllegalArgumentException("TableSchema must not be null");
    }
    this.schema = schema;
    if (this.values == null || this.values.length != schema.getColumnCount()) {
      this.values = new Object[schema.getColumnCount()];
    }
  }

  public Object[] getValues() {
    return this.values;
  }

  public Object getValue(int index) {
    return this.values[index];
  }

  public void setValue(int index, Object value) {
    this.values[index] = value;
  }

  public void clearValues() {
    if (this.values != null) {
      Arrays.fill(this.values, null);
    }
  }

  private void ensureSchemaInitialized() {
    if (this.schema == null) {
      throw new IllegalStateException(
          "TableSchema is not initialized on GenericSqoopRecord. "
          + "Ensure Configuration contains " + TableSchema.CONF_TABLE_SCHEMA
          + " or call setSchema() first.");
    }
    if (this.values == null || this.values.length != this.schema.getColumnCount()) {
      this.values = new Object[this.schema.getColumnCount()];
    }
  }

  private TableSchema buildSchemaFromResultSet(ResultSet rs) throws SQLException {
    ResultSetMetaData meta = rs.getMetaData();
    int colCount = meta.getColumnCount();
    TableSchema inferred = new TableSchema("query_result");
    for (int i = 1; i <= colCount; i++) {
      String colName = meta.getColumnLabel(i);
      if (colName == null || colName.isEmpty()) {
        colName = meta.getColumnName(i);
      }
      if (colName == null || colName.isEmpty()) {
        colName = "_RESULT_" + i;
      }
      int sqlType = meta.getColumnType(i);
      if (sqlType == Types.INTEGER && !meta.isSigned(i)) {
        sqlType = Types.BIGINT;
      }
      int precision = meta.getPrecision(i);
      int scale = meta.getScale(i);
      String dbTypeName = meta.getColumnTypeName(i);
      inferred.addColumn(colName, sqlType, precision, scale, dbTypeName);
    }
    return inferred;
  }

  @Override
  public void readFields(ResultSet rs) throws SQLException {
    if (this.schema == null) {
      setSchema(buildSchemaFromResultSet(rs));
    } else if (this.values == null || this.values.length != this.schema.getColumnCount()) {
      this.values = new Object[this.schema.getColumnCount()];
    }

    int colCount = this.schema.getColumnCount();
    for (int i = 0; i < colCount; i++) {
      int colNum = i + 1;
      int sqlType = this.schema.getSqlType(i);
      switch (sqlType) {
        case Types.BIT:
        case Types.BOOLEAN:
          this.values[i] = JdbcWritableBridge.readBoolean(colNum, rs);
          break;
        case Types.TINYINT:
        case Types.SMALLINT:
        case Types.INTEGER:
          this.values[i] = JdbcWritableBridge.readInteger(colNum, rs);
          break;
        case Types.BIGINT:
          this.values[i] = JdbcWritableBridge.readLong(colNum, rs);
          break;
        case Types.REAL:
          this.values[i] = JdbcWritableBridge.readFloat(colNum, rs);
          break;
        case Types.FLOAT:
        case Types.DOUBLE:
          this.values[i] = JdbcWritableBridge.readDouble(colNum, rs);
          break;
        case Types.DECIMAL:
        case Types.NUMERIC:
          this.values[i] = JdbcWritableBridge.readBigDecimal(colNum, rs);
          break;
        case Types.DATE:
          this.values[i] = JdbcWritableBridge.readDate(colNum, rs);
          break;
        case Types.TIME:
        case Types.TIME_WITH_TIMEZONE:
          this.values[i] = JdbcWritableBridge.readTime(colNum, rs);
          break;
        case Types.TIMESTAMP:
        case Types.TIMESTAMP_WITH_TIMEZONE:
          this.values[i] = JdbcWritableBridge.readTimestamp(colNum, rs);
          break;
        case Types.BINARY:
        case Types.VARBINARY:
        case Types.LONGVARBINARY:
        case Types.BLOB:
          this.values[i] = rs.getBytes(colNum);
          break;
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
          this.values[i] = JdbcWritableBridge.readString(colNum, rs);
          break;
      }
    }
  }

  @Override
  public void write(PreparedStatement stmt) throws SQLException {
    write(stmt, 0);
  }

  @Override
  public int write(PreparedStatement stmt, int offset) throws SQLException {
    ensureSchemaInitialized();
    int colCount = this.schema.getColumnCount();
    for (int i = 0; i < colCount; i++) {
      int paramIdx = i + 1 + offset;
      int sqlType = this.schema.getSqlType(i);
      Object val = this.values[i];

      if (val == null) {
        stmt.setNull(paramIdx, normalizeNullSqlType(sqlType));
        continue;
      }

      switch (sqlType) {
        case Types.BIT:
        case Types.BOOLEAN:
          JdbcWritableBridge.writeBoolean(toBoolean(val), paramIdx, sqlType, stmt);
          break;
        case Types.TINYINT:
        case Types.SMALLINT:
        case Types.INTEGER:
          JdbcWritableBridge.writeInteger(toInteger(val), paramIdx, sqlType, stmt);
          break;
        case Types.BIGINT:
          JdbcWritableBridge.writeLong(toLong(val), paramIdx, sqlType, stmt);
          break;
        case Types.REAL:
          JdbcWritableBridge.writeFloat(toFloat(val), paramIdx, sqlType, stmt);
          break;
        case Types.FLOAT:
        case Types.DOUBLE:
          JdbcWritableBridge.writeDouble(toDouble(val), paramIdx, sqlType, stmt);
          break;
        case Types.DECIMAL:
        case Types.NUMERIC:
          JdbcWritableBridge.writeBigDecimal(toBigDecimal(val), paramIdx, sqlType, stmt);
          break;
        case Types.DATE:
          JdbcWritableBridge.writeDate(toDate(val), paramIdx, sqlType, stmt);
          break;
        case Types.TIME:
        case Types.TIME_WITH_TIMEZONE:
          JdbcWritableBridge.writeTime(toTime(val), paramIdx, Types.TIME, stmt);
          break;
        case Types.TIMESTAMP:
        case Types.TIMESTAMP_WITH_TIMEZONE:
          JdbcWritableBridge.writeTimestamp(toTimestamp(val), paramIdx, Types.TIMESTAMP, stmt);
          break;
        case Types.BINARY:
        case Types.VARBINARY:
        case Types.LONGVARBINARY:
        case Types.BLOB:
          stmt.setBytes(paramIdx, toBytes(val));
          break;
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
          JdbcWritableBridge.writeString(val.toString(), paramIdx,
              normalizeNullSqlType(sqlType), stmt);
          break;
      }
    }
    return colCount;
  }

  private static int normalizeNullSqlType(int sqlType) {
    if (sqlType == Types.TIMESTAMP_WITH_TIMEZONE) {
      return Types.TIMESTAMP;
    }
    if (sqlType == Types.TIME_WITH_TIMEZONE) {
      return Types.TIME;
    }
    return sqlType;
  }

  @Override
  public void write(DataOutput out) throws IOException {
    int len = this.values != null ? this.values.length : 0;
    out.writeInt(len);
    for (int i = 0; i < len; i++) {
      Object val = this.values[i];
      if (val == null) {
        out.writeByte(TAG_NULL);
      } else if (val instanceof Boolean) {
        out.writeByte(TAG_BOOLEAN);
        out.writeBoolean(((Boolean) val).booleanValue());
      } else if (val instanceof Byte) {
        out.writeByte(TAG_BYTE);
        out.writeByte(((Byte) val).byteValue());
      } else if (val instanceof Short) {
        out.writeByte(TAG_SHORT);
        out.writeShort(((Short) val).shortValue());
      } else if (val instanceof Integer) {
        out.writeByte(TAG_INT);
        out.writeInt(((Integer) val).intValue());
      } else if (val instanceof Long) {
        out.writeByte(TAG_LONG);
        out.writeLong(((Long) val).longValue());
      } else if (val instanceof Float) {
        out.writeByte(TAG_FLOAT);
        out.writeFloat(((Float) val).floatValue());
      } else if (val instanceof Double) {
        out.writeByte(TAG_DOUBLE);
        out.writeDouble(((Double) val).doubleValue());
      } else if (val instanceof String) {
        out.writeByte(TAG_STRING);
        Text.writeString(out, (String) val);
      } else if (val instanceof BigDecimal) {
        BigDecimal bd = (BigDecimal) val;
        byte[] unscaled = bd.unscaledValue().toByteArray();
        out.writeByte(TAG_BIGDECIMAL);
        out.writeInt(bd.scale());
        out.writeInt(unscaled.length);
        out.write(unscaled);
      } else if (val instanceof Timestamp) {
        Timestamp ts = (Timestamp) val;
        out.writeByte(TAG_TIMESTAMP);
        out.writeLong(ts.getTime());
        out.writeInt(ts.getNanos());
      } else if (val instanceof Date) {
        out.writeByte(TAG_DATE);
        out.writeLong(((Date) val).getTime());
      } else if (val instanceof Time) {
        out.writeByte(TAG_TIME);
        out.writeLong(((Time) val).getTime());
      } else if (val instanceof byte[]) {
        byte[] bytes = (byte[]) val;
        out.writeByte(TAG_BYTES);
        out.writeInt(bytes.length);
        out.write(bytes);
      } else if (val instanceof BytesWritable) {
        BytesWritable bw = (BytesWritable) val;
        int blen = bw.getLength();
        out.writeByte(TAG_BYTES);
        out.writeInt(blen);
        out.write(bw.getBytes(), 0, blen);
      } else {
        out.writeByte(TAG_STRING);
        Text.writeString(out, val.toString());
      }
    }
  }

  @Override
  public void readFields(DataInput in) throws IOException {
    int len = in.readInt();
    if (this.values == null || this.values.length != len) {
      this.values = new Object[len];
    }
    for (int i = 0; i < len; i++) {
      byte tag = in.readByte();
      switch (tag) {
        case TAG_NULL:
          this.values[i] = null;
          break;
        case TAG_BOOLEAN:
          this.values[i] = Boolean.valueOf(in.readBoolean());
          break;
        case TAG_BYTE:
          this.values[i] = Byte.valueOf(in.readByte());
          break;
        case TAG_SHORT:
          this.values[i] = Short.valueOf(in.readShort());
          break;
        case TAG_INT:
          this.values[i] = Integer.valueOf(in.readInt());
          break;
        case TAG_LONG:
          this.values[i] = Long.valueOf(in.readLong());
          break;
        case TAG_FLOAT:
          this.values[i] = Float.valueOf(in.readFloat());
          break;
        case TAG_DOUBLE:
          this.values[i] = Double.valueOf(in.readDouble());
          break;
        case TAG_STRING:
          this.values[i] = Text.readString(in);
          break;
        case TAG_BIGDECIMAL: {
          int scale = in.readInt();
          int byteLen = in.readInt();
          byte[] unscaled = new byte[byteLen];
          in.readFully(unscaled);
          this.values[i] = new BigDecimal(new BigInteger(unscaled), scale);
          break;
        }
        case TAG_DATE:
          this.values[i] = new Date(in.readLong());
          break;
        case TAG_TIME:
          this.values[i] = new Time(in.readLong());
          break;
        case TAG_TIMESTAMP: {
          long time = in.readLong();
          int nanos = in.readInt();
          Timestamp ts = new Timestamp(time);
          ts.setNanos(nanos);
          this.values[i] = ts;
          break;
        }
        case TAG_BYTES: {
          int byteLen = in.readInt();
          byte[] bytes = new byte[byteLen];
          in.readFully(bytes);
          this.values[i] = bytes;
          break;
        }
        default:
          throw new IOException("Unknown serialized value tag: " + tag);
      }
    }
  }

  // --------------------------------------------------------------------------
  // Parquet Group bidirectional conversion
  // --------------------------------------------------------------------------

  /**
   * Convert this record into a Parquet {@link Group} conforming to the schema
   * produced by {@link TableSchema#toParquetMessageType()}.
   */
  public Group toParquetGroup() {
    ensureSchemaInitialized();
    return toParquetGroup(this.schema.toParquetMessageType());
  }

  /**
   * Convert this record into a Parquet {@link Group} conforming to the given
   * {@link MessageType}.
   */
  public Group toParquetGroup(MessageType parquetSchema) {
    ensureSchemaInitialized();
    if (parquetSchema == null) {
      throw new IllegalArgumentException("Parquet MessageType must not be null");
    }
    SimpleGroup group = new SimpleGroup(parquetSchema);
    int fieldCount = Math.min(this.schema.getColumnCount(), parquetSchema.getFieldCount());

    for (int i = 0; i < fieldCount; i++) {
      Object val = this.values[i];
      if (val == null) {
        continue;
      }

      PrimitiveType fieldType = parquetSchema.getType(i).asPrimitiveType();
      PrimitiveTypeName primType = fieldType.getPrimitiveTypeName();
      OriginalType origType = fieldType.getOriginalType();

      switch (primType) {
        case BOOLEAN:
          group.add(i, toBoolean(val).booleanValue());
          break;

        case INT32:
          if (origType == OriginalType.DATE) {
            Date date = toDate(val);
            group.add(i, (int) date.toLocalDate().toEpochDay());
          } else if (origType == OriginalType.DECIMAL) {
            DecimalMetadata decMeta = fieldType.getDecimalMetadata();
            BigDecimal bd = toBigDecimal(val)
                .setScale(decMeta.getScale(), RoundingMode.HALF_UP);
            group.add(i, bd.unscaledValue().intValueExact());
          } else if (origType == OriginalType.TIME_MILLIS) {
            Time t = toTime(val);
            group.add(i, (int) Math.floorMod(t.getTime(), SECONDS_PER_DAY * 1000L));
          } else {
            group.add(i, toInteger(val).intValue());
          }
          break;

        case INT64:
          if (origType == OriginalType.TIMESTAMP_MILLIS) {
            group.add(i, toTimestamp(val).getTime());
          } else if (origType == OriginalType.TIMESTAMP_MICROS) {
            group.add(i, timestampToEpochMicros(toTimestamp(val)));
          } else if (origType == OriginalType.DECIMAL) {
            DecimalMetadata decMeta = fieldType.getDecimalMetadata();
            BigDecimal bd = toBigDecimal(val)
                .setScale(decMeta.getScale(), RoundingMode.HALF_UP);
            group.add(i, bd.unscaledValue().longValueExact());
          } else {
            group.add(i, toLong(val).longValue());
          }
          break;

        case INT96:
          group.add(i, timestampToNanoTime(toTimestamp(val)));
          break;

        case FLOAT:
          group.add(i, toFloat(val).floatValue());
          break;

        case DOUBLE:
          group.add(i, toDouble(val).doubleValue());
          break;

        case FIXED_LEN_BYTE_ARRAY:
          if (origType == OriginalType.DECIMAL) {
            DecimalMetadata decMeta = fieldType.getDecimalMetadata();
            byte[] encoded = bigDecimalToFixedLengthBytes(
                toBigDecimal(val), decMeta.getScale(), fieldType.getTypeLength());
            group.add(i, Binary.fromConstantByteArray(encoded));
          } else {
            group.add(i, Binary.fromConstantByteArray(toBytes(val)));
          }
          break;

        case BINARY:
          if (origType == OriginalType.DECIMAL) {
            DecimalMetadata decMeta = fieldType.getDecimalMetadata();
            BigDecimal bd = toBigDecimal(val)
                .setScale(decMeta.getScale(), RoundingMode.HALF_UP);
            group.add(i, Binary.fromConstantByteArray(bd.unscaledValue().toByteArray()));
          } else if (origType == OriginalType.UTF8) {
            group.add(i, val.toString());
          } else {
            group.add(i, Binary.fromConstantByteArray(toBytes(val)));
          }
          break;

        default:
          throw new IllegalArgumentException(
              "Unsupported Parquet primitive type: " + primType);
      }
    }

    return group;
  }

  /**
   * Populate this record's values from a Parquet {@link Group}.
   *
   * Resolves columns by name (exact, then case-insensitive), falling back to
   * positional mapping when schemas have matching arity.
   */
  public void readFromParquetGroup(Group group) {
    ensureSchemaInitialized();
    clearValues();
    if (group == null) {
      return;
    }

    GroupType groupType = group.getType();
    int parquetFieldCount = groupType.getFieldCount();
    int colCount = this.schema.getColumnCount();

    Map<String, Integer> parquetLowerMap = new HashMap<String, Integer>(parquetFieldCount * 2);
    for (int p = 0; p < parquetFieldCount; p++) {
      String pName = groupType.getFieldName(p);
      String lower = pName.toLowerCase(Locale.ROOT);
      if (!parquetLowerMap.containsKey(lower)) {
        parquetLowerMap.put(lower, Integer.valueOf(p));
      }
    }

    for (int i = 0; i < colCount; i++) {
      String colName = this.schema.getColumnName(i);
      int parquetIdx = resolveParquetFieldIndex(
          groupType, parquetLowerMap, colName, i, colCount, parquetFieldCount);
      if (parquetIdx < 0) {
        this.values[i] = null;
        continue;
      }

      if (group.getFieldRepetitionCount(parquetIdx) == 0) {
        this.values[i] = null;
        continue;
      }

      PrimitiveType fieldType = groupType.getType(parquetIdx).asPrimitiveType();
      Object raw = extractParquetValue(group, parquetIdx, fieldType);
      this.values[i] = coerceToSqlType(raw, this.schema.getSqlType(i));
    }
  }

  /**
   * Create a new {@link GenericSqoopRecord} populated from a Parquet {@link Group}.
   */
  public static GenericSqoopRecord fromParquetGroup(Group group, TableSchema schema) {
    GenericSqoopRecord record = new GenericSqoopRecord(schema);
    record.readFromParquetGroup(group);
    return record;
  }

  private static int resolveParquetFieldIndex(GroupType groupType,
      Map<String, Integer> lowerMap, String colName, int colIdx,
      int schemaColCount, int parquetFieldCount) {
    if (groupType.containsField(colName)) {
      return groupType.getFieldIndex(colName);
    }
    Integer lowerIdx = lowerMap.get(colName.toLowerCase(Locale.ROOT));
    if (lowerIdx != null) {
      return lowerIdx.intValue();
    }
    if (schemaColCount == parquetFieldCount && colIdx < parquetFieldCount) {
      return colIdx;
    }
    return -1;
  }

  private static Object extractParquetValue(Group group, int fieldIdx, PrimitiveType fieldType) {
    PrimitiveTypeName primType = fieldType.getPrimitiveTypeName();
    OriginalType origType = fieldType.getOriginalType();

    switch (primType) {
      case BOOLEAN:
        return Boolean.valueOf(group.getBoolean(fieldIdx, 0));

      case INT32: {
        int intVal = group.getInteger(fieldIdx, 0);
        if (origType == OriginalType.DATE) {
          return Date.valueOf(LocalDate.ofEpochDay(intVal));
        } else if (origType == OriginalType.DECIMAL) {
          DecimalMetadata decMeta = fieldType.getDecimalMetadata();
          return BigDecimal.valueOf(intVal, decMeta != null ? decMeta.getScale() : 0);
        } else if (origType == OriginalType.TIME_MILLIS) {
          return new Time(intVal);
        }
        return Integer.valueOf(intVal);
      }

      case INT64: {
        long longVal = group.getLong(fieldIdx, 0);
        if (origType == OriginalType.TIMESTAMP_MILLIS) {
          return new Timestamp(longVal);
        } else if (origType == OriginalType.TIMESTAMP_MICROS) {
          return epochMicrosToTimestamp(longVal);
        } else if (origType == OriginalType.TIME_MICROS) {
          return new Time(longVal / 1000L);
        } else if (origType == OriginalType.DECIMAL) {
          DecimalMetadata decMeta = fieldType.getDecimalMetadata();
          return BigDecimal.valueOf(longVal, decMeta != null ? decMeta.getScale() : 0);
        }
        return Long.valueOf(longVal);
      }

      case INT96: {
        Binary int96 = group.getInt96(fieldIdx, 0);
        return nanoTimeToTimestamp(NanoTime.fromBinary(int96));
      }

      case FLOAT:
        return Float.valueOf(group.getFloat(fieldIdx, 0));

      case DOUBLE:
        return Double.valueOf(group.getDouble(fieldIdx, 0));

      case FIXED_LEN_BYTE_ARRAY:
      case BINARY: {
        Binary binary = group.getBinary(fieldIdx, 0);
        if (origType == OriginalType.DECIMAL) {
          DecimalMetadata decMeta = fieldType.getDecimalMetadata();
          int scale = decMeta != null ? decMeta.getScale() : 0;
          return new BigDecimal(new BigInteger(binary.getBytes()), scale);
        } else if (origType == OriginalType.UTF8) {
          return binary.toStringUsingUTF8();
        }
        byte[] src = binary.getBytes();
        return Arrays.copyOf(src, src.length);
      }

      default:
        return group.getValueToString(fieldIdx, 0);
    }
  }

  // --------------------------------------------------------------------------
  // ORC OrcStruct bidirectional conversion
  // --------------------------------------------------------------------------

  /**
   * Convert this record into an ORC {@link OrcStruct} conforming to the schema
   * produced by {@link TableSchema#toOrcTypeDescription()}.
   */
  public OrcStruct toOrcStruct() {
    ensureSchemaInitialized();
    return toOrcStruct(this.schema.toOrcTypeDescription());
  }

  /**
   * Convert this record into an ORC {@link OrcStruct} conforming to the given
   * {@link TypeDescription}.
   */
  public OrcStruct toOrcStruct(TypeDescription orcSchema) {
    ensureSchemaInitialized();
    if (orcSchema == null) {
      throw new IllegalArgumentException("ORC TypeDescription must not be null");
    }
    OrcStruct struct = new OrcStruct(orcSchema);
    List<TypeDescription> children = orcSchema.getChildren();
    int fieldCount = Math.min(this.schema.getColumnCount(), children.size());

    for (int i = 0; i < fieldCount; i++) {
      Object val = this.values[i];
      if (val == null) {
        struct.setFieldValue(i, null);
        continue;
      }

      TypeDescription fieldType = children.get(i);
      switch (fieldType.getCategory()) {
        case BOOLEAN:
          struct.setFieldValue(i, new BooleanWritable(toBoolean(val).booleanValue()));
          break;
        case BYTE:
          struct.setFieldValue(i, new ByteWritable(toByte(val).byteValue()));
          break;
        case SHORT:
          struct.setFieldValue(i, new ShortWritable(toShort(val).shortValue()));
          break;
        case INT:
          struct.setFieldValue(i, new IntWritable(toInteger(val).intValue()));
          break;
        case LONG:
          struct.setFieldValue(i, new LongWritable(toLong(val).longValue()));
          break;
        case FLOAT:
          struct.setFieldValue(i, new FloatWritable(toFloat(val).floatValue()));
          break;
        case DOUBLE:
          struct.setFieldValue(i, new DoubleWritable(toDouble(val).doubleValue()));
          break;
        case BINARY:
          struct.setFieldValue(i, new BytesWritable(toBytes(val)));
          break;
        case DATE: {
          Date date = toDate(val);
          struct.setFieldValue(i, new DateWritable((int) date.toLocalDate().toEpochDay()));
          break;
        }
        case TIMESTAMP:
        case TIMESTAMP_INSTANT: {
          Timestamp ts = toTimestamp(val);
          OrcTimestamp orcTs = new OrcTimestamp(ts.getTime());
          orcTs.setNanos(ts.getNanos());
          struct.setFieldValue(i, orcTs);
          break;
        }
        case DECIMAL: {
          BigDecimal bd = toBigDecimal(val);
          int targetPrecision = fieldType.getPrecision();
          int targetScale = fieldType.getScale();
          BigDecimal scaled = bd.setScale(targetScale, RoundingMode.HALF_UP);
          HiveDecimal hiveDecimal = HiveDecimal.create(scaled);
          if (hiveDecimal == null) {
            throw new IllegalArgumentException(
                "Decimal value " + bd + " cannot be represented as HiveDecimal("
                + targetPrecision + ", " + targetScale + ")");
          }
          HiveDecimalWritable hdw = new HiveDecimalWritable();
          hdw.set(hiveDecimal, targetPrecision, targetScale);
          if (!hdw.isSet()) {
            throw new IllegalArgumentException(
                "Decimal value " + bd + " exceeds ORC precision/scale ("
                + targetPrecision + ", " + targetScale + ")");
          }
          struct.setFieldValue(i, hdw);
          break;
        }
        case STRING:
        case VARCHAR:
        case CHAR:
        default:
          struct.setFieldValue(i, new Text(val.toString()));
          break;
      }
    }

    return struct;
  }

  /**
   * Populate this record's values from an ORC {@link OrcStruct}.
   *
   * Resolves columns by name (exact, then case-insensitive), falling back to
   * positional mapping when schemas have matching arity.
   */
  public void readFromOrcStruct(OrcStruct struct) {
    ensureSchemaInitialized();
    clearValues();
    if (struct == null) {
      return;
    }

    TypeDescription orcSchema = struct.getSchema();
    List<String> orcFieldNames = orcSchema != null ? orcSchema.getFieldNames() : null;
    int orcFieldCount = struct.getNumFields();
    int colCount = this.schema.getColumnCount();

    Map<String, Integer> exactMap = new HashMap<String, Integer>(orcFieldCount * 2);
    Map<String, Integer> lowerMap = new HashMap<String, Integer>(orcFieldCount * 2);
    if (orcFieldNames != null) {
      for (int p = 0; p < orcFieldNames.size(); p++) {
        String fname = orcFieldNames.get(p);
        exactMap.put(fname, Integer.valueOf(p));
        String lower = fname.toLowerCase(Locale.ROOT);
        if (!lowerMap.containsKey(lower)) {
          lowerMap.put(lower, Integer.valueOf(p));
        }
      }
    }

    for (int i = 0; i < colCount; i++) {
      String colName = this.schema.getColumnName(i);
      int orcIdx = resolveOrcFieldIndex(
          exactMap, lowerMap, colName, i, colCount, orcFieldCount);
      if (orcIdx < 0) {
        this.values[i] = null;
        continue;
      }

      WritableComparable<?> fieldVal = struct.getFieldValue(orcIdx);
      if (fieldVal == null) {
        this.values[i] = null;
        continue;
      }

      Object raw = extractOrcValue(fieldVal);
      this.values[i] = coerceToSqlType(raw, this.schema.getSqlType(i));
    }
  }

  /**
   * Create a new {@link GenericSqoopRecord} populated from an ORC {@link OrcStruct}.
   */
  public static GenericSqoopRecord fromOrcStruct(OrcStruct struct, TableSchema schema) {
    GenericSqoopRecord record = new GenericSqoopRecord(schema);
    record.readFromOrcStruct(struct);
    return record;
  }

  private static int resolveOrcFieldIndex(Map<String, Integer> exactMap,
      Map<String, Integer> lowerMap, String colName, int colIdx,
      int schemaColCount, int orcFieldCount) {
    Integer idx = exactMap.get(colName);
    if (idx != null) {
      return idx.intValue();
    }
    idx = lowerMap.get(colName.toLowerCase(Locale.ROOT));
    if (idx != null) {
      return idx.intValue();
    }
    if (schemaColCount == orcFieldCount && colIdx < orcFieldCount) {
      return colIdx;
    }
    return -1;
  }

  private static Object extractOrcValue(WritableComparable<?> fieldVal) {
    if (fieldVal instanceof BooleanWritable) {
      return Boolean.valueOf(((BooleanWritable) fieldVal).get());
    } else if (fieldVal instanceof ByteWritable) {
      return Byte.valueOf(((ByteWritable) fieldVal).get());
    } else if (fieldVal instanceof ShortWritable) {
      return Short.valueOf(((ShortWritable) fieldVal).get());
    } else if (fieldVal instanceof IntWritable) {
      return Integer.valueOf(((IntWritable) fieldVal).get());
    } else if (fieldVal instanceof LongWritable) {
      return Long.valueOf(((LongWritable) fieldVal).get());
    } else if (fieldVal instanceof FloatWritable) {
      return Float.valueOf(((FloatWritable) fieldVal).get());
    } else if (fieldVal instanceof DoubleWritable) {
      return Double.valueOf(((DoubleWritable) fieldVal).get());
    } else if (fieldVal instanceof Text) {
      return fieldVal.toString();
    } else if (fieldVal instanceof BytesWritable) {
      BytesWritable bw = (BytesWritable) fieldVal;
      return Arrays.copyOf(bw.getBytes(), bw.getLength());
    } else if (fieldVal instanceof DateWritable) {
      DateWritable dw = (DateWritable) fieldVal;
      return Date.valueOf(LocalDate.ofEpochDay(dw.getDays()));
    } else if (fieldVal instanceof OrcTimestamp) {
      OrcTimestamp orcTs = (OrcTimestamp) fieldVal;
      Timestamp ts = new Timestamp(orcTs.getTime());
      ts.setNanos(orcTs.getNanos());
      return ts;
    } else if (fieldVal instanceof Timestamp) {
      Timestamp src = (Timestamp) fieldVal;
      Timestamp ts = new Timestamp(src.getTime());
      ts.setNanos(src.getNanos());
      return ts;
    } else if (fieldVal instanceof HiveDecimalWritable) {
      HiveDecimalWritable hdw = (HiveDecimalWritable) fieldVal;
      if (!hdw.isSet()) {
        return null;
      }
      HiveDecimal hd = hdw.getHiveDecimal();
      return hd != null ? hd.bigDecimalValue() : null;
    }
    return fieldVal.toString();
  }

  // --------------------------------------------------------------------------
  // SqoopRecord abstract & metadata methods
  // --------------------------------------------------------------------------

  @Override
  public void loadLargeObjects(com.cloudera.sqoop.lib.LargeObjectLoader objLoader)
      throws SQLException, IOException, InterruptedException {
    // All binary/character columns are loaded inline in readFields(ResultSet).
  }

  @Override
  public int getClassFormatVersion() {
    return CLASS_FORMAT_VERSION;
  }

  @Override
  public Map<String, Object> getFieldMap() {
    ensureSchemaInitialized();
    Map<String, Object> map = new LinkedHashMap<String, Object>(this.schema.getColumnCount() * 2);
    for (int i = 0; i < this.schema.getColumnCount(); i++) {
      map.put(this.schema.getColumnName(i), this.values[i]);
    }
    return map;
  }

  @Override
  public void setField(String fieldName, Object fieldVal) {
    ensureSchemaInitialized();
    int idx = this.schema.getColumnIndex(fieldName);
    if (idx < 0) {
      throw new RuntimeException("No such field: " + fieldName);
    }
    this.values[idx] = fieldVal;
  }

  @Override
  public Object clone() throws CloneNotSupportedException {
    GenericSqoopRecord copy = (GenericSqoopRecord) super.clone();
    copy.parser = null;
    if (this.values != null) {
      copy.values = new Object[this.values.length];
      for (int i = 0; i < this.values.length; i++) {
        copy.values[i] = cloneValue(this.values[i]);
      }
    }
    return copy;
  }

  private static Object cloneValue(Object val) {
    if (val == null) {
      return null;
    }
    if (val instanceof byte[]) {
      byte[] bytes = (byte[]) val;
      return Arrays.copyOf(bytes, bytes.length);
    }
    if (val instanceof BytesWritable) {
      BytesWritable bw = (BytesWritable) val;
      return new BytesWritable(Arrays.copyOf(bw.getBytes(), bw.getLength()));
    }
    if (val instanceof Timestamp) {
      Timestamp src = (Timestamp) val;
      Timestamp dst = new Timestamp(src.getTime());
      dst.setNanos(src.getNanos());
      return dst;
    }
    if (val instanceof Date) {
      return new Date(((Date) val).getTime());
    }
    if (val instanceof Time) {
      return new Time(((Time) val).getTime());
    }
    return val;
  }

  @Override
  public String toString() {
    return toString(com.cloudera.sqoop.lib.DelimiterSet.DEFAULT_DELIMITERS, true);
  }

  @Override
  public String toString(com.cloudera.sqoop.lib.DelimiterSet delimiters) {
    return toString(delimiters, true);
  }

  @Override
  public String toString(boolean useRecordDelim) {
    return toString(com.cloudera.sqoop.lib.DelimiterSet.DEFAULT_DELIMITERS, useRecordDelim);
  }

  @Override
  public String toString(com.cloudera.sqoop.lib.DelimiterSet delimiters, boolean useRecordDelim) {
    StringBuilder sb = new StringBuilder();
    char fieldDelim = delimiters.getFieldsTerminatedBy();
    int len = this.values != null ? this.values.length : 0;
    for (int i = 0; i < len; i++) {
      if (i > 0) {
        sb.append(fieldDelim);
      }
      String strVal = formatValueForString(this.values[i]);
      sb.append(com.cloudera.sqoop.lib.FieldFormatter.escapeAndEnclose(strVal, delimiters));
    }
    if (useRecordDelim) {
      sb.append(delimiters.getLinesTerminatedBy());
    }
    return sb.toString();
  }

  private static String formatValueForString(Object val) {
    if (val == null) {
      return "null";
    }
    if (val instanceof byte[]) {
      return new BytesWritable((byte[]) val).toString();
    }
    return val.toString();
  }

  private com.cloudera.sqoop.lib.RecordParser getRecordParser() {
    if (this.parser == null) {
      this.parser = new com.cloudera.sqoop.lib.RecordParser(
          com.cloudera.sqoop.lib.DelimiterSet.DEFAULT_DELIMITERS);
    }
    return this.parser;
  }

  private void loadFromParsedFields(List<String> fields) {
    ensureSchemaInitialized();
    clearValues();
    int count = Math.min(fields.size(), this.schema.getColumnCount());
    for (int i = 0; i < count; i++) {
      String token = fields.get(i);
      if (token == null || "null".equals(token)) {
        this.values[i] = null;
      } else {
        this.values[i] = coerceToSqlType(token, this.schema.getSqlType(i));
      }
    }
  }

  @Override
  public void parse(CharSequence s) throws com.cloudera.sqoop.lib.RecordParser.ParseError {
    loadFromParsedFields(getRecordParser().parseRecord(s));
  }

  @Override
  public void parse(Text s) throws com.cloudera.sqoop.lib.RecordParser.ParseError {
    loadFromParsedFields(getRecordParser().parseRecord(s));
  }

  @Override
  public void parse(byte[] s) throws com.cloudera.sqoop.lib.RecordParser.ParseError {
    loadFromParsedFields(getRecordParser().parseRecord(s));
  }

  @Override
  public void parse(char[] s) throws com.cloudera.sqoop.lib.RecordParser.ParseError {
    loadFromParsedFields(getRecordParser().parseRecord(s));
  }

  @Override
  public void parse(ByteBuffer s) throws com.cloudera.sqoop.lib.RecordParser.ParseError {
    loadFromParsedFields(getRecordParser().parseRecord(s));
  }

  @Override
  public void parse(CharBuffer s) throws com.cloudera.sqoop.lib.RecordParser.ParseError {
    loadFromParsedFields(getRecordParser().parseRecord(s));
  }

  // --------------------------------------------------------------------------
  // Type conversion helpers
  // --------------------------------------------------------------------------

  private static Object coerceToSqlType(Object raw, int sqlType) {
    if (raw == null) {
      return null;
    }
    switch (sqlType) {
      case Types.BIT:
      case Types.BOOLEAN:
        return toBoolean(raw);
      case Types.TINYINT:
      case Types.SMALLINT:
      case Types.INTEGER:
        return toInteger(raw);
      case Types.BIGINT:
        return toLong(raw);
      case Types.REAL:
        return toFloat(raw);
      case Types.FLOAT:
      case Types.DOUBLE:
        return toDouble(raw);
      case Types.DECIMAL:
      case Types.NUMERIC:
        return toBigDecimal(raw);
      case Types.DATE:
        return toDate(raw);
      case Types.TIME:
      case Types.TIME_WITH_TIMEZONE:
        return toTime(raw);
      case Types.TIMESTAMP:
      case Types.TIMESTAMP_WITH_TIMEZONE:
        return toTimestamp(raw);
      case Types.BINARY:
      case Types.VARBINARY:
      case Types.LONGVARBINARY:
      case Types.BLOB:
        return toBytes(raw);
      default:
        return raw instanceof byte[]
            ? new String((byte[]) raw, java.nio.charset.StandardCharsets.UTF_8)
            : raw.toString();
    }
  }

  private static Boolean toBoolean(Object val) {
    if (val instanceof Boolean) {
      return (Boolean) val;
    }
    if (val instanceof Number) {
      return Boolean.valueOf(((Number) val).intValue() != 0);
    }
    return Boolean.valueOf(BooleanParser.valueOf(val.toString()));
  }

  private static Byte toByte(Object val) {
    if (val instanceof Byte) {
      return (Byte) val;
    }
    if (val instanceof Number) {
      return Byte.valueOf(((Number) val).byteValue());
    }
    return Byte.valueOf(val.toString().trim());
  }

  private static Short toShort(Object val) {
    if (val instanceof Short) {
      return (Short) val;
    }
    if (val instanceof Number) {
      return Short.valueOf(((Number) val).shortValue());
    }
    return Short.valueOf(val.toString().trim());
  }

  private static Integer toInteger(Object val) {
    if (val instanceof Integer) {
      return (Integer) val;
    }
    if (val instanceof Number) {
      return Integer.valueOf(((Number) val).intValue());
    }
    return Integer.valueOf(val.toString().trim());
  }

  private static Long toLong(Object val) {
    if (val instanceof Long) {
      return (Long) val;
    }
    if (val instanceof Number) {
      return Long.valueOf(((Number) val).longValue());
    }
    return Long.valueOf(val.toString().trim());
  }

  private static Float toFloat(Object val) {
    if (val instanceof Float) {
      return (Float) val;
    }
    if (val instanceof Number) {
      return Float.valueOf(((Number) val).floatValue());
    }
    return Float.valueOf(val.toString().trim());
  }

  private static Double toDouble(Object val) {
    if (val instanceof Double) {
      return (Double) val;
    }
    if (val instanceof Number) {
      return Double.valueOf(((Number) val).doubleValue());
    }
    return Double.valueOf(val.toString().trim());
  }

  private static BigDecimal toBigDecimal(Object val) {
    if (val instanceof BigDecimal) {
      return (BigDecimal) val;
    }
    if (val instanceof BigInteger) {
      return new BigDecimal((BigInteger) val);
    }
    if (val instanceof Byte || val instanceof Short
        || val instanceof Integer || val instanceof Long) {
      return BigDecimal.valueOf(((Number) val).longValue());
    }
    if (val instanceof Number) {
      return BigDecimal.valueOf(((Number) val).doubleValue());
    }
    return new BigDecimal(val.toString().trim());
  }

  private static Date toDate(Object val) {
    if (val instanceof Date) {
      return (Date) val;
    }
    if (val instanceof Timestamp) {
      return Date.valueOf(((Timestamp) val).toLocalDateTime().toLocalDate());
    }
    if (val instanceof java.util.Date) {
      return new Date(((java.util.Date) val).getTime());
    }
    if (val instanceof Number) {
      return Date.valueOf(LocalDate.ofEpochDay(((Number) val).longValue()));
    }
    return Date.valueOf(val.toString().trim());
  }

  private static Time toTime(Object val) {
    if (val instanceof Time) {
      return (Time) val;
    }
    if (val instanceof Timestamp) {
      return new Time(((Timestamp) val).getTime());
    }
    if (val instanceof Number) {
      return new Time(((Number) val).longValue());
    }
    return Time.valueOf(val.toString().trim());
  }

  private static Timestamp toTimestamp(Object val) {
    if (val instanceof Timestamp) {
      return (Timestamp) val;
    }
    if (val instanceof java.util.Date) {
      return new Timestamp(((java.util.Date) val).getTime());
    }
    if (val instanceof Number) {
      return new Timestamp(((Number) val).longValue());
    }
    return Timestamp.valueOf(val.toString().trim());
  }

  private static byte[] toBytes(Object val) {
    if (val instanceof byte[]) {
      return (byte[]) val;
    }
    if (val instanceof BytesWritable) {
      BytesWritable bw = (BytesWritable) val;
      return Arrays.copyOf(bw.getBytes(), bw.getLength());
    }
    if (val instanceof ByteBuffer) {
      ByteBuffer buf = ((ByteBuffer) val).slice();
      byte[] out = new byte[buf.remaining()];
      buf.get(out);
      return out;
    }
    return val.toString().getBytes(java.nio.charset.StandardCharsets.UTF_8);
  }

  private static NanoTime timestampToNanoTime(Timestamp ts) {
    long epochSeconds = Math.floorDiv(ts.getTime(), 1000L);
    long daysSinceEpoch = Math.floorDiv(epochSeconds, SECONDS_PER_DAY);
    long secondsOfDay = Math.floorMod(epochSeconds, SECONDS_PER_DAY);
    int julianDay = (int) (daysSinceEpoch + JULIAN_EPOCH_OFFSET_DAYS);
    long timeOfDayNanos = secondsOfDay * NANOS_PER_SECOND + ts.getNanos();
    return new NanoTime(julianDay, timeOfDayNanos);
  }

  private static Timestamp nanoTimeToTimestamp(NanoTime nanoTime) {
    long daysSinceEpoch = nanoTime.getJulianDay() - JULIAN_EPOCH_OFFSET_DAYS;
    long timeOfDayNanos = nanoTime.getTimeOfDayNanos();
    long secondsOfDay = Math.floorDiv(timeOfDayNanos, NANOS_PER_SECOND);
    int nanos = (int) Math.floorMod(timeOfDayNanos, NANOS_PER_SECOND);
    long epochSeconds = daysSinceEpoch * SECONDS_PER_DAY + secondsOfDay;
    Timestamp ts = new Timestamp(epochSeconds * 1000L);
    ts.setNanos(nanos);
    return ts;
  }

  private static long timestampToEpochMicros(Timestamp ts) {
    long epochSeconds = Math.floorDiv(ts.getTime(), 1000L);
    return epochSeconds * MICROS_PER_SECOND + (ts.getNanos() / 1000L);
  }

  private static Timestamp epochMicrosToTimestamp(long epochMicros) {
    long epochSeconds = Math.floorDiv(epochMicros, MICROS_PER_SECOND);
    int nanos = (int) (Math.floorMod(epochMicros, MICROS_PER_SECOND) * 1000L);
    Timestamp ts = new Timestamp(epochSeconds * 1000L);
    ts.setNanos(nanos);
    return ts;
  }

  private static byte[] bigDecimalToFixedLengthBytes(
      BigDecimal bd, int scale, int fixedByteLength) {
    BigInteger unscaled = bd.setScale(scale, RoundingMode.HALF_UP).unscaledValue();
    byte[] raw = unscaled.toByteArray();
    if (raw.length > fixedByteLength) {
      throw new IllegalArgumentException(
          "Decimal value " + bd + " requires " + raw.length
          + " bytes, exceeding Parquet FIXED_LEN_BYTE_ARRAY length " + fixedByteLength);
    }
    if (raw.length == fixedByteLength) {
      return raw;
    }
    byte[] padded = new byte[fixedByteLength];
    byte signPad = unscaled.signum() < 0 ? (byte) 0xFF : (byte) 0x00;
    Arrays.fill(padded, 0, fixedByteLength - raw.length, signPad);
    System.arraycopy(raw, 0, padded, fixedByteLength - raw.length, raw.length);
    return padded;
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) {
      return true;
    }
    if (!(o instanceof GenericSqoopRecord)) {
      return false;
    }
    GenericSqoopRecord that = (GenericSqoopRecord) o;
    if (this.values == null && that.values == null) {
      return true;
    }
    if (this.values == null || that.values == null
        || this.values.length != that.values.length) {
      return false;
    }
    for (int i = 0; i < this.values.length; i++) {
      Object a = this.values[i];
      Object b = that.values[i];
      if (a == b) {
        continue;
      }
      if (a == null || b == null) {
        return false;
      }
      if (a instanceof byte[] && b instanceof byte[]) {
        if (!Arrays.equals((byte[]) a, (byte[]) b)) {
          return false;
        }
      } else if (!a.equals(b)) {
        return false;
      }
    }
    return true;
  }

  @Override
  public int hashCode() {
    if (this.values == null) {
      return 0;
    }
    int result = 1;
    for (Object v : this.values) {
      int h;
      if (v == null) {
        h = 0;
      } else if (v instanceof byte[]) {
        h = Arrays.hashCode((byte[]) v);
      } else {
        h = v.hashCode();
      }
      result = 31 * result + h;
    }
    return result;
  }
}
