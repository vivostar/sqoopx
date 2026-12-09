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
import java.util.Locale;

import org.apache.commons.logging.Log;
import org.apache.commons.logging.LogFactory;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.NullWritable;
import org.apache.hadoop.mapreduce.InputFormat;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.OutputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;
import org.apache.orc.OrcConf;
import org.apache.orc.TypeDescription;
import org.apache.orc.mapred.OrcStruct;
import org.apache.orc.mapreduce.OrcOutputFormat;
import org.apache.sqoop.lib.TableSchema;
import org.apache.sqoop.mapreduce.DataDrivenImportJob;

import com.cloudera.sqoop.SqoopOptions;
import com.cloudera.sqoop.manager.ImportJobContext;
import com.cloudera.sqoop.mapreduce.db.DataDrivenDBInputFormat;

/**
 * MapReduce job that imports rows from a relational database into HDFS
 * ORC files using native orc-mapreduce OrcOutputFormat and OrcStruct.
 */
public class OrcImportJob extends DataDrivenImportJob {

  public static final Log LOG = LogFactory.getLog(
      OrcImportJob.class.getName());

  public OrcImportJob(final SqoopOptions opts) {
    super(opts, OrcImportMapper.class, DataDrivenDBInputFormat.class,
        OrcOutputFormat.class, null);
  }

  public OrcImportJob(final SqoopOptions opts,
      final Class<? extends InputFormat> inputFormatClass,
      ImportJobContext context) {
    super(opts, OrcImportMapper.class,
        inputFormatClass != null ? inputFormatClass : DataDrivenDBInputFormat.class,
        OrcOutputFormat.class, context);
  }

  @Override
  protected Class<? extends Mapper> getMapperClass() {
    return OrcImportMapper.class;
  }

  @Override
  protected Class<? extends OutputFormat> getOutputFormatClass() {
    return OrcOutputFormat.class;
  }

  @Override
  protected void configureOutputFormat(Job job, String tableName,
      String tableClassName) throws ClassNotFoundException, IOException {
    Configuration conf = job.getConfiguration();
    TableSchema tableSchema = TableSchema.fromConf(conf);
    if (tableSchema == null) {
      throw new IOException(
          "Missing serialized TableSchema in Configuration under key '"
          + TableSchema.CONF_TABLE_SCHEMA + "' for ORC import.");
    }

    TypeDescription orcSchema = tableSchema.toOrcTypeDescription();
    conf.set(OrcConf.MAPRED_OUTPUT_SCHEMA.getAttribute(), orcSchema.toString());
    job.setOutputFormatClass(OrcOutputFormat.class);

    configureCompression(conf);

    if (getContext() != null && getContext().getDestination() != null) {
      Path outputPath = getContext().getDestination();
      FileOutputFormat.setOutputPath(job, outputPath);
    }

    LOG.info("Configured ORC OrcOutputFormat with schema: "
        + orcSchema.toString());
  }

  @Override
  protected void configureMapper(Job job, String tableName,
      String tableClassName) throws IOException {
    job.setMapperClass(OrcImportMapper.class);
    job.setOutputKeyClass(NullWritable.class);
    job.setOutputValueClass(OrcStruct.class);
  }

  private void configureCompression(Configuration conf) {
    if (options == null || !options.shouldUseCompression()) {
      return;
    }
    String orcCodec = resolveOrcCodec(options.getCompressionCodec());
    OrcConf.COMPRESS.setString(conf, orcCodec);
    LOG.info("Using ORC compression codec: " + orcCodec);
  }

  static String resolveOrcCodec(String codecOption) {
    if (codecOption == null || codecOption.trim().isEmpty()) {
      return "ZLIB";
    }
    String normalized = codecOption.trim().toLowerCase(Locale.ROOT);
    if (normalized.contains("snappy")) {
      return "SNAPPY";
    } else if (normalized.contains("zlib") || normalized.contains("gzip")
        || normalized.contains("deflate")) {
      return "ZLIB";
    } else if (normalized.contains("lzo")) {
      return "LZO";
    } else if (normalized.contains("lz4")) {
      return "LZ4";
    } else if (normalized.contains("zstd")) {
      return "ZSTD";
    } else if (normalized.contains("none") || normalized.contains("uncompressed")) {
      return "NONE";
    }
    return codecOption.trim().toUpperCase(Locale.ROOT);
  }
}
