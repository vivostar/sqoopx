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

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.io.NullWritable;
import org.apache.orc.mapred.OrcStruct;
import org.apache.sqoop.lib.GenericSqoopRecord;
import org.apache.sqoop.lib.SqoopRecord;
import org.apache.sqoop.lib.TableSchema;
import org.apache.sqoop.mapreduce.AutoProgressMapper;

/**
 * Mapper that reads native ORC OrcStruct records from OrcInputFormat and
 * emits GenericSqoopRecord keys paired with NullWritable values for
 * ExportOutputFormat.
 */
public class OrcExportMapper
    extends AutoProgressMapper<NullWritable, OrcStruct, SqoopRecord, NullWritable> {

  private TableSchema tableSchema;
  private GenericSqoopRecord record;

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
    this.record = new GenericSqoopRecord(this.tableSchema);
  }

  @Override
  protected void map(NullWritable key, OrcStruct val, Context context)
      throws IOException, InterruptedException {
    if (val == null) {
      return;
    }
    this.record.readFromOrcStruct(val);
    context.write(this.record, NullWritable.get());
  }
}
