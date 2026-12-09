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

package org.apache.sqoop.tool;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import org.apache.commons.cli.CommandLine;
import org.apache.commons.cli.OptionBuilder;
import org.apache.commons.logging.Log;
import org.apache.commons.logging.LogFactory;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.util.StringUtils;
import org.apache.sqoop.lib.TableSchema;
import org.apache.sqoop.manager.SqlManager;

import com.cloudera.sqoop.SqoopOptions;
import com.cloudera.sqoop.SqoopOptions.InvalidOptionsException;
import com.cloudera.sqoop.cli.RelatedOptions;
import com.cloudera.sqoop.cli.ToolOptions;

/**
 * Tool that resolves database table or query metadata into a serialized
 * {@link TableSchema} stored in Hadoop Configuration, replacing dynamic Java
 * ORM code generation.
 */
public class CodeGenTool extends com.cloudera.sqoop.tool.BaseSqoopTool {

  public static final Log LOG = LogFactory.getLog(CodeGenTool.class.getName());

  private List<String> generatedJarFiles;

  public CodeGenTool() {
    super("codegen");
    generatedJarFiles = new ArrayList<String>();
  }

  /**
   * @return a list of jar files generated as part of this import process
   * (always empty in zero-codegen mode).
   */
  public List<String> getGeneratedJarFiles() {
    return new ArrayList<String>(generatedJarFiles);
  }

  /**
   * Probe target table or free-form query column metadata via {@link #manager},
   * build a {@link TableSchema}, serialize it as Base64 into
   * {@code options.getConf()}, and return {@code null} (no dynamic jar).
   *
   * @param options Sqoop job options
   * @param tableName target table name, or null when using {@code --query}
   * @return always {@code null}
   * @throws IOException if metadata extraction or schema serialization fails
   */
  public String generateORM(SqoopOptions options, String tableName)
      throws IOException {
    String sqlQuery = options.getSqlQuery();
    if (tableName == null && sqlQuery == null) {
      throw new IOException(
          "Either --table or --query must be specified to resolve table schema.");
    }

    String[] colNames;
    if (tableName != null) {
      String[] dbOutCols = options.getDbOutputColumns();
      if (dbOutCols != null && dbOutCols.length > 0) {
        colNames = dbOutCols;
      } else {
        colNames = manager.getColumnNames(tableName);
      }
      if (colNames == null || colNames.length == 0) {
        throw new IOException(
            "Could not retrieve column names for table: " + tableName);
      }
    } else {
      if (sqlQuery.indexOf(SqlManager.SUBSTITUTE_TOKEN) == -1) {
        throw new IOException("Query [" + sqlQuery + "] must contain '"
            + SqlManager.SUBSTITUTE_TOKEN + "' in WHERE clause.");
      }
      colNames = manager.getColumnNamesForQuery(sqlQuery);
      if (colNames == null || colNames.length == 0) {
        throw new IOException(
            "Could not retrieve column names for query: " + sqlQuery);
      }
    }

    Map<String, List<Integer>> colInfoMap = null;
    try {
      colInfoMap = manager.getColumnInfo(tableName, sqlQuery);
    } catch (UnsupportedOperationException uoe) {
      LOG.debug("ConnManager does not support getColumnInfo; falling back to getColumnTypes", uoe);
    }

    Map<String, Integer> colTypesMap = null;
    if (colInfoMap == null) {
      colTypesMap = manager.getColumnTypes(tableName, sqlQuery);
      if (colTypesMap == null) {
        throw new IOException("Could not retrieve column types for "
            + (tableName != null ? "table " + tableName : "query"));
      }
    }

    Map<String, String> colTypeNamesMap = manager.getColumnTypeNames(tableName, sqlQuery);

    String schemaName = tableName != null ? tableName : "query_result";
    TableSchema tableSchema = new TableSchema(schemaName);

    for (String colName : colNames) {
      int sqlType;
      int precision = 0;
      int scale = 0;

      if (colInfoMap != null) {
        List<Integer> info = findColumnValue(colInfoMap, colName);
        if (info == null || info.isEmpty()) {
          throw new IOException(
              "Column metadata not found for column '" + colName
              + "' in " + schemaName);
        }
        sqlType = info.get(0).intValue();
        precision = info.size() > 1 && info.get(1) != null ? info.get(1).intValue() : 0;
        scale = info.size() > 2 && info.get(2) != null ? info.get(2).intValue() : 0;
      } else {
        Integer typeVal = findColumnValue(colTypesMap, colName);
        if (typeVal == null) {
          throw new IOException(
              "SQL type not found for column '" + colName
              + "' in " + schemaName);
        }
        sqlType = typeVal.intValue();
      }

      String dbTypeName = colTypeNamesMap != null
          ? findColumnValue(colTypeNamesMap, colName)
          : null;
      tableSchema.addColumn(colName, sqlType, precision, scale,
          dbTypeName != null ? dbTypeName : "");
    }

    Configuration conf = options.getConf();
    if (conf == null) {
      conf = new Configuration();
      options.setConf(conf);
    }
    String encodedSchema = TableSchema.toBase64(tableSchema);
    conf.set(TableSchema.CONF_TABLE_SCHEMA, encodedSchema);

    LOG.info("Resolved TableSchema for " + schemaName + " with "
        + tableSchema.getColumnCount() + " column(s) into Configuration.");
    return null;
  }

  private static <V> V findColumnValue(Map<String, V> map, String colName) {
    if (map == null || colName == null) {
      return null;
    }
    if (map.containsKey(colName)) {
      return map.get(colName);
    }
    for (Map.Entry<String, V> entry : map.entrySet()) {
      if (colName.equalsIgnoreCase(entry.getKey())) {
        return entry.getValue();
      }
    }
    return null;
  }

  @Override
  /** {@inheritDoc} */
  public int run(SqoopOptions options) {
    if (!init(options)) {
      return 1;
    }

    try {
      generateORM(options, options.getTableName());
    } catch (IOException ioe) {
      LOG.error("Encountered IOException running codegen job: "
          + StringUtils.stringifyException(ioe));
      rethrowIfRequired(options, ioe);
      return 1;
    } finally {
      destroy(options);
    }

    return 0;
  }

  @Override
  /** Configure the command-line arguments we expect to receive */
  public void configureOptions(ToolOptions toolOptions) {

    toolOptions.addUniqueOptions(getCommonOptions());

    RelatedOptions codeGenOpts = getCodeGenOpts(false);
    codeGenOpts.addOption(OptionBuilder.withArgName("table-name")
        .hasArg()
        .withDescription("Table to resolve schema for")
        .withLongOpt(TABLE_ARG)
        .create());
    codeGenOpts.addOption(OptionBuilder.withArgName("statement")
        .hasArg()
        .withDescription("SQL 'statement' to resolve schema for")
        .withLongOpt(SQL_QUERY_ARG)
        .create(SQL_QUERY_SHORT_ARG));
    toolOptions.addUniqueOptions(codeGenOpts);

    toolOptions.addUniqueOptions(getOutputFormatOptions());
    toolOptions.addUniqueOptions(getInputFormatOptions());
    toolOptions.addUniqueOptions(getHiveOptions(true));
  }

  @Override
  /** {@inheritDoc} */
  public void printHelp(ToolOptions toolOptions) {
    super.printHelp(toolOptions);
    System.out.println("");
    System.out.println(
        "At minimum, you must specify --connect and --table");
  }

  @Override
  /** {@inheritDoc} */
  public void applyOptions(CommandLine in, SqoopOptions out)
      throws InvalidOptionsException {

    if (in.hasOption(TABLE_ARG)) {
      out.setTableName(in.getOptionValue(TABLE_ARG));
    }
    if (in.hasOption(SQL_QUERY_ARG)) {
      out.setSqlQuery(in.getOptionValue(SQL_QUERY_ARG));
    }

    applyCommonOptions(in, out);
    applyOutputFormatOptions(in, out);
    applyInputFormatOptions(in, out);
    applyCodeGenOptions(in, out, false);
    applyHiveOptions(in, out);
  }

  @Override
  /** {@inheritDoc} */
  public void validateOptions(SqoopOptions options)
      throws InvalidOptionsException {

    if (hasUnrecognizedArgs(extraArguments)) {
      throw new InvalidOptionsException(HELP_STR);
    }

    validateCommonOptions(options);
    validateCodeGenOptions(options);
    validateOutputFormatOptions(options);
    validateHiveOptions(options);

    if (options.getTableName() == null
     && options.getSqlQuery() == null) {
      throw new InvalidOptionsException(
          "--" + TABLE_ARG + " or --" + SQL_QUERY_ARG
        + " is required for codegen. " + HELP_STR);
    } else if (options.getTableName() != null
            && options.getSqlQuery() != null) {
      throw new InvalidOptionsException(
          "Cannot specify --" + TABLE_ARG + " and --" + SQL_QUERY_ARG
        + " together. " + HELP_STR);
    }
  }
}

