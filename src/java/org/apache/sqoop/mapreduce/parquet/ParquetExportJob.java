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

package org.apache.sqoop.mapreduce.parquet;

import java.io.IOException;

import org.apache.hadoop.io.NullWritable;
import org.apache.hadoop.mapreduce.InputFormat;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.OutputFormat;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.parquet.hadoop.example.ExampleInputFormat;
import org.apache.sqoop.lib.GenericSqoopRecord;
import org.apache.sqoop.mapreduce.JdbcExportJob;

import com.cloudera.sqoop.config.ConfigurationHelper;
import com.cloudera.sqoop.manager.ExportJobContext;
import com.cloudera.sqoop.mapreduce.db.DBConfiguration;

/**
 * MapReduce job that exports native HDFS Parquet files into a relational
 * database using ExampleInputFormat and ParquetExportMapper.
 */
public class ParquetExportJob extends JdbcExportJob {

  public ParquetExportJob(final ExportJobContext context) {
    super(context, ParquetExportMapper.class, ExampleInputFormat.class, null);
  }

  public ParquetExportJob(final ExportJobContext ctxt,
      final Class<? extends Mapper> mapperClass,
      final Class<? extends InputFormat> inputFormatClass,
      final Class<? extends OutputFormat> outputFormatClass) {
    super(ctxt,
        mapperClass != null ? mapperClass : ParquetExportMapper.class,
        inputFormatClass != null ? inputFormatClass : ExampleInputFormat.class,
        outputFormatClass);
  }

  @Override
  protected Class<? extends InputFormat> getInputFormatClass() {
    return ExampleInputFormat.class;
  }

  @Override
  protected Class<? extends Mapper> getMapperClass() {
    return ParquetExportMapper.class;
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
