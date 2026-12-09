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

package org.apache.sqoop.mapreduce.orc;

import java.io.IOException;
import java.util.Map;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.NullWritable;
import org.apache.orc.OrcConf;
import org.apache.orc.TypeDescription;
import org.apache.orc.mapred.OrcStruct;
import org.apache.sqoop.lib.GenericSqoopRecord;
import org.apache.sqoop.lib.SqoopRecord;
import org.apache.sqoop.lib.TableSchema;
import org.apache.sqoop.mapreduce.AutoProgressMapper;

/**
 * Mapper that converts incoming GenericSqoopRecord rows from JDBC splits into
 * native ORC OrcStruct records for OrcOutputFormat.
 */
public class OrcImportMapper
    extends AutoProgressMapper<LongWritable, SqoopRecord, NullWritable, OrcStruct> {

  private TableSchema tableSchema;
  private TypeDescription orcSchema;
  private GenericSqoopRecord adapterRecord;

  @Override
  protected void setup(Context context)
      throws IOException, InterruptedException {
    super.setup(context);
    Configuration conf = context.getConfiguration();
    this.tableSchema = TableSchema.fromConf(conf);
    if (this.tableSchema == null) {
      throw new IOException(
          "Missing serialized TableSchema in Configuration under key '"
          + TableSchema.CONF_TABLE_SCHEMA + "'.");
    }

    String schemaStr = conf.get(OrcConf.MAPRED_OUTPUT_SCHEMA.getAttribute());
    if (schemaStr != null && !schemaStr.trim().isEmpty()) {
      this.orcSchema = TypeDescription.fromString(schemaStr);
    } else {
      this.orcSchema = this.tableSchema.toOrcTypeDescription();
    }
    this.adapterRecord = new GenericSqoopRecord(this.tableSchema);
  }

  protected TypeDescription getOrcSchema() {
    return this.orcSchema;
  }

  @Override
  protected void map(LongWritable key, SqoopRecord val, Context context)
      throws IOException, InterruptedException {
    if (val == null) {
      return;
    }

    GenericSqoopRecord genericRecord;
    if (val instanceof GenericSqoopRecord) {
      genericRecord = (GenericSqoopRecord) val;
      if (genericRecord.getSchema() == null) {
        genericRecord.setSchema(this.tableSchema);
      }
    } else {
      this.adapterRecord.clearValues();
      Map<String, Object> fieldMap = val.getFieldMap();
      for (Map.Entry<String, Object> entry : fieldMap.entrySet()) {
        int colIdx = this.tableSchema.getColumnIndex(entry.getKey());
        if (colIdx >= 0) {
          this.adapterRecord.setValue(colIdx, entry.getValue());
        }
      }
      genericRecord = this.adapterRecord;
    }

    OrcStruct struct = genericRecord.toOrcStruct(this.orcSchema);
    context.write(NullWritable.get(), struct);
  }
}
