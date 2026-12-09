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

import org.apache.hadoop.io.NullWritable;
import org.apache.hadoop.mapreduce.InputFormat;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.OutputFormat;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.orc.mapreduce.OrcInputFormat;
import org.apache.sqoop.lib.GenericSqoopRecord;
import org.apache.sqoop.mapreduce.JdbcExportJob;

import com.cloudera.sqoop.config.ConfigurationHelper;
import com.cloudera.sqoop.manager.ExportJobContext;
import com.cloudera.sqoop.mapreduce.db.DBConfiguration;

/**
 * MapReduce job that exports native HDFS ORC files into a relational
 * database using OrcInputFormat and OrcExportMapper.
 */
public class OrcExportJob extends JdbcExportJob {

  public OrcExportJob(final ExportJobContext context) {
    super(context, OrcExportMapper.class, OrcInputFormat.class, null);
  }

  public OrcExportJob(final ExportJobContext ctxt,
      final Class<? extends Mapper> mapperClass,
      final Class<? extends InputFormat> inputFormatClass,
      final Class<? extends OutputFormat> outputFormatClass) {
    super(ctxt,
        mapperClass != null ? mapperClass : OrcExportMapper.class,
        inputFormatClass != null ? inputFormatClass : OrcInputFormat.class,
        outputFormatClass);
  }

  @Override
  protected Class<? extends InputFormat> getInputFormatClass() {
    return OrcInputFormat.class;
  }

  @Override
  protected Class<? extends Mapper> getMapperClass() {
    return OrcExportMapper.class;
  }

  @Override
  protected void configureInputFormat(Job job, String tableName,
      String tableClassName, String splitByCol)
      throws ClassNotFoundException, IOException {
    job.setInputFormatClass(getInputFormatClass());
    FileInputFormat.addInputPath(job, getInputPath());
    new DBConfiguration(job.getConfiguration()).setInputClass(GenericSqoopRecord.class);
  }

  @Override
  protected void configureMapper(Job job, String tableName,
      String tableClassName) throws ClassNotFoundException, IOException {
    job.setMapperClass(getMapperClass());
    ConfigurationHelper.setJobMapSpeculativeExecution(job, false);
    job.setMapOutputKeyClass(GenericSqoopRecord.class);
    job.setMapOutputValueClass(NullWritable.class);
  }
}
