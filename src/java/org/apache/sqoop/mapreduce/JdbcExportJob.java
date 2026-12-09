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

import java.io.IOException;

import org.apache.commons.logging.Log;
import org.apache.commons.logging.LogFactory;
import org.apache.hadoop.io.NullWritable;
import org.apache.hadoop.mapreduce.InputFormat;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.OutputFormat;
import org.apache.orc.mapreduce.OrcInputFormat;
import org.apache.parquet.hadoop.example.ExampleInputFormat;
import org.apache.sqoop.lib.GenericSqoopRecord;
import org.apache.sqoop.mapreduce.orc.OrcExportMapper;
import org.apache.sqoop.mapreduce.parquet.ParquetExportMapper;

import com.cloudera.sqoop.SqoopOptions;
import com.cloudera.sqoop.config.ConfigurationHelper;
import com.cloudera.sqoop.manager.ConnManager;
import com.cloudera.sqoop.manager.ExportJobContext;
import com.cloudera.sqoop.mapreduce.ExportJobBase;
import com.cloudera.sqoop.mapreduce.db.DBConfiguration;
import com.cloudera.sqoop.mapreduce.db.DBOutputFormat;

/**
 * Run an export using JDBC (JDBC-based ExportOutputFormat) with schema-driven
 * GenericSqoopRecord.
 */
public class JdbcExportJob extends ExportJobBase {

  private FileType fileType;

  public static final Log LOG = LogFactory.getLog(
      JdbcExportJob.class.getName());

  public JdbcExportJob(final ExportJobContext context) {
    super(context);
  }

  public JdbcExportJob(final ExportJobContext ctxt,
      final Class<? extends Mapper> mapperClass,
      final Class<? extends InputFormat> inputFormatClass,
      final Class<? extends OutputFormat> outputFormatClass) {
    super(ctxt, mapperClass, inputFormatClass, outputFormatClass);
  }

  @Override
  protected void configureInputFormat(Job job, String tableName,
      String tableClassName, String splitByCol)
      throws ClassNotFoundException, IOException {

    fileType = getInputFileType();

    super.configureInputFormat(job, tableName, tableClassName, splitByCol);
    new DBConfiguration(job.getConfiguration())
        .setInputClass(GenericSqoopRecord.class);
  }

  @Override
  protected Class<? extends InputFormat> getInputFormatClass()
      throws ClassNotFoundException {
    if (this.inputFormatClass != null) {
      return this.inputFormatClass;
    }
    if (fileType == FileType.PARQUET_FILE
        || (options != null && options.getFileLayout() == SqoopOptions.FileLayout.ParquetFile)) {
      return ExampleInputFormat.class;
    }
    if (options != null && options.getFileLayout() == SqoopOptions.FileLayout.OrcFile) {
      return OrcInputFormat.class;
    }
    return super.getInputFormatClass();
  }

  @Override
  protected Class<? extends Mapper> getMapperClass() {
    if (this.mapperClass != null) {
      return this.mapperClass;
    }
    if (fileType == FileType.PARQUET_FILE
        || (options != null && options.getFileLayout() == SqoopOptions.FileLayout.ParquetFile)) {
      return ParquetExportMapper.class;
    }
    if (options != null && options.getFileLayout() == SqoopOptions.FileLayout.OrcFile) {
      return OrcExportMapper.class;
    }
    return ParquetExportMapper.class;
  }

  @Override
  protected void configureMapper(Job job, String tableName,
      String tableClassName) throws ClassNotFoundException, IOException {
    job.setMapperClass(getMapperClass());
    ConfigurationHelper.setJobMapSpeculativeExecution(job, false);
    job.setMapOutputKeyClass(GenericSqoopRecord.class);
    job.setMapOutputValueClass(NullWritable.class);
  }

  @Override
  protected void configureOutputFormat(Job job, String tableName,
      String tableClassName) throws IOException {

    ConnManager mgr = context.getConnManager();
    try {
      String username = options.getUsername();
      if (null == username || username.length() == 0) {
        DBConfiguration.configureDB(job.getConfiguration(),
            mgr.getDriverClass(),
            options.getConnectString(),
            options.getConnectionParams());
      } else {
        DBConfiguration.configureDB(job.getConfiguration(),
            mgr.getDriverClass(),
            options.getConnectString(),
            username, options.getPassword(),
            options.getConnectionParams());
      }

      String [] colNames = options.getColumns();
      if (null == colNames) {
        colNames = mgr.getColumnNames(tableName);
      }

      if (mgr.escapeTableNameOnExport()) {
        DBOutputFormat.setOutput(job, mgr.escapeTableName(tableName), mgr.escapeColNames(colNames));
      } else {
        DBOutputFormat.setOutput(job, tableName, mgr.escapeColNames(colNames));
      }

      job.setOutputFormatClass(getOutputFormatClass());
      new DBConfiguration(job.getConfiguration())
          .setInputClass(GenericSqoopRecord.class);
      job.getConfiguration().set(SQOOP_EXPORT_TABLE_CLASS_KEY,
          GenericSqoopRecord.class.getName());
    } catch (ClassNotFoundException cnfe) {
      throw new IOException("Could not load OutputFormat", cnfe);
    }
  }

}

