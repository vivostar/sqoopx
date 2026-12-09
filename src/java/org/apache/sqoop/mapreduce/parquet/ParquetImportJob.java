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
import java.util.Locale;

import org.apache.commons.logging.Log;
import org.apache.commons.logging.LogFactory;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.mapreduce.InputFormat;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.OutputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;
import org.apache.parquet.example.data.Group;
import org.apache.parquet.hadoop.ParquetOutputFormat;
import org.apache.parquet.hadoop.example.ExampleOutputFormat;
import org.apache.parquet.hadoop.metadata.CompressionCodecName;
import org.apache.parquet.schema.MessageType;
import org.apache.sqoop.lib.TableSchema;
import org.apache.sqoop.mapreduce.DataDrivenImportJob;

import com.cloudera.sqoop.SqoopOptions;
import com.cloudera.sqoop.manager.ImportJobContext;
import com.cloudera.sqoop.mapreduce.db.DataDrivenDBInputFormat;

/**
 * MapReduce job that imports rows from a relational database into HDFS
 * Parquet files using native parquet-hadoop ExampleOutputFormat and Group.
 */
public class ParquetImportJob extends DataDrivenImportJob {

  public static final Log LOG = LogFactory.getLog(
      ParquetImportJob.class.getName());

  public ParquetImportJob(final SqoopOptions opts) {
    super(opts, ParquetImportMapper.class, DataDrivenDBInputFormat.class,
        ExampleOutputFormat.class, null);
  }

  public ParquetImportJob(final SqoopOptions opts,
      final Class<? extends InputFormat> inputFormatClass,
      ImportJobContext context) {
    super(opts, ParquetImportMapper.class,
        inputFormatClass != null ? inputFormatClass : DataDrivenDBInputFormat.class,
        ExampleOutputFormat.class, context);
  }

  @Override
  protected Class<? extends Mapper> getMapperClass() {
    return ParquetImportMapper.class;
  }

  @Override
  protected Class<? extends OutputFormat> getOutputFormatClass() {
    return ExampleOutputFormat.class;
  }

  @Override
  protected void configureOutputFormat(Job job, String tableName,
      String tableClassName) throws ClassNotFoundException, IOException {
    Configuration conf = job.getConfiguration();
    TableSchema tableSchema = TableSchema.fromConf(conf);
    if (tableSchema == null) {
      throw new IOException(
          "Missing serialized TableSchema in Configuration under key '"
          + TableSchema.CONF_TABLE_SCHEMA + "' for Parquet import.");
    }

    MessageType messageType = tableSchema.toParquetMessageType();
    job.setOutputFormatClass(ExampleOutputFormat.class);
    ExampleOutputFormat.setSchema(job, messageType);

    configureCompression(job);

    if (getContext() != null && getContext().getDestination() != null) {
      Path outputPath = getContext().getDestination();
      FileOutputFormat.setOutputPath(job, outputPath);
    }

    LOG.info("Configured Parquet ExampleOutputFormat with schema: "
        + messageType.toString());
  }

  @Override
  protected void configureMapper(Job job, String tableName,
      String tableClassName) throws IOException {
    job.setMapperClass(ParquetImportMapper.class);
    job.setOutputKeyClass(Void.class);
    job.setOutputValueClass(Group.class);
  }

  private void configureCompression(Job job) {
    if (options == null || !options.shouldUseCompression()) {
      return;
    }
    CompressionCodecName codecName = resolveParquetCodec(options.getCompressionCodec());
    ParquetOutputFormat.setCompression(job, codecName);
    LOG.info("Using Parquet compression codec: " + codecName);
  }

  static CompressionCodecName resolveParquetCodec(String codecOption) {
    if (codecOption == null || codecOption.trim().isEmpty()) {
      return CompressionCodecName.SNAPPY;
    }
    String normalized = codecOption.trim().toLowerCase(Locale.ROOT);
    if (normalized.contains("snappy")) {
      return CompressionCodecName.SNAPPY;
    } else if (normalized.contains("gzip") || normalized.contains("deflate")) {
      return CompressionCodecName.GZIP;
    } else if (normalized.contains("lzo")) {
      return CompressionCodecName.LZO;
    } else if (normalized.contains("zstd")) {
      return CompressionCodecName.ZSTD;
    } else if (normalized.contains("lz4")) {
      return CompressionCodecName.LZ4;
    } else if (normalized.contains("brotli")) {
      return CompressionCodecName.BROTLI;
    } else if (normalized.contains("uncompressed") || normalized.equals("none")) {
      return CompressionCodecName.UNCOMPRESSED;
    }
    return CompressionCodecName.fromConf(codecOption.trim());
  }
}
