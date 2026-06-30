/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package com.bocom.rdss.core.streaming.launcher.sql;

import com.bocom.rdss.core.streaming.launcher.runtime.SqlJobRuntime;
import com.bocom.rdss.core.streaming.launcher.runtime.StreamTableJobRuntime;

import org.apache.flink.api.java.utils.ParameterTool;
import org.apache.flink.table.api.TableConfig;
import org.apache.flink.table.api.TableResult;

import java.io.IOException;
import java.util.List;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/** Executes SQL text against Table or StreamTable runtimes. */
public final class TableSqlExecutor {

  public static final String CLASSPATH_PREFIX = JobSqlLoader.CLASSPATH_PREFIX;
  public static final String DEFAULT_SQL_DIRECTORY = JobSqlLoader.DEFAULT_SQL_DIRECTORY;

  private TableSqlExecutor() {}

  public static int executeDiscoveredSql(SqlJobRuntime runtime) throws IOException {
    return executeSqlPath(runtime.parameter(), sqlExecutionContext(runtime));
  }

  public static int executeDiscoveredSql(StreamTableJobRuntime runtime) throws IOException {
    return executeSqlPath(runtime.parameter(), sqlExecutionContext(runtime));
  }

  public static String loadJobSql(SqlJobRuntime runtime, String sqlPath) throws IOException {
    return JobSqlLoader.loadJobSql(runtime, sqlPath);
  }

  public static String loadJobSql(StreamTableJobRuntime runtime, String sqlPath)
      throws IOException {
    return JobSqlLoader.loadJobSql(runtime, sqlPath);
  }

  public static int executeJobSql(SqlJobRuntime runtime, String sqlPath) throws IOException {
    return executeSql(loadJobSql(runtime, sqlPath), sqlExecutionContext(runtime));
  }

  public static int executeJobSql(StreamTableJobRuntime runtime, String sqlPath)
      throws IOException {
    return executeSql(loadJobSql(runtime, sqlPath), sqlExecutionContext(runtime));
  }

  public static boolean hasJobSqlResources(ParameterTool parameterTool) {
    return JobSqlLoader.hasJobSqlResources(parameterTool);
  }

  public static List<String> requireJobSqlResources(ParameterTool parameterTool) {
    return JobSqlLoader.requireJobSqlResources(parameterTool);
  }

  public static boolean isSqlPath(String sqlOrPath) {
    return JobSqlLoader.isSqlPath(sqlOrPath);
  }

  public static String loadSql(String sqlPath, ParameterTool parameterTool) throws IOException {
    return JobSqlLoader.loadSql(sqlPath, parameterTool);
  }

  public static String loadJobSql(String sqlPath, ParameterTool parameterTool) throws IOException {
    return JobSqlLoader.loadJobSql(sqlPath, parameterTool);
  }

  public static String resolveJobSqlPath(String sqlPath) {
    return JobSqlLoader.resolveJobSqlPath(sqlPath);
  }

  public static List<String> discoverJobSqlResources(ParameterTool parameterTool) {
    return JobSqlLoader.discoverJobSqlResources(parameterTool);
  }

  static int executeSqlPath(ParameterTool parameterTool, SqlExecutionContext context)
      throws IOException {
    int statementCount = 0;
    for (String sqlResource : JobSqlLoader.discoverJobSqlResources(parameterTool)) {
      statementCount +=
          executeSql(JobSqlLoader.loadClasspathSql(sqlResource, sqlResource), context);
    }
    return statementCount;
  }

  private static SqlExecutionContext sqlExecutionContext(final SqlJobRuntime runtime) {
    return new SqlExecutionContext() {
      @Override
      public TableConfig tableConfig() {
        return runtime.context().tableConfig();
      }

      @Override
      public TableResult executeSql(String statement) {
        return runtime.context().executeSql(statement);
      }
    };
  }

  private static SqlExecutionContext sqlExecutionContext(final StreamTableJobRuntime runtime) {
    return new SqlExecutionContext() {
      @Override
      public TableConfig tableConfig() {
        return runtime.context().tableConfig();
      }

      @Override
      public TableResult executeSql(String statement) {
        return runtime.context().executeSql(statement);
      }
    };
  }

  static int executeSql(String sql, SqlExecutionContext context) {
    String statement = trimTrailingSemicolon(sql);
    if (statement.isEmpty()) {
      return 0;
    }
    if (!applySetCommand(context, statement)) {
      context.executeSql(statement);
    }
    return 1;
  }

  private static String trimTrailingSemicolon(String sql) {
    String statement = sql == null ? "" : sql.trim();
    while (statement.endsWith(";")) {
      statement = statement.substring(0, statement.length() - 1).trim();
    }
    return statement;
  }

  private static boolean applySetCommand(SqlExecutionContext context, String statement) {
    Matcher matcher = SET_STATEMENT_PATTERN.matcher(statement);
    if (!matcher.matches()) {
      return false;
    }
    context
        .tableConfig()
        .getConfiguration()
        .setString(unquote(matcher.group(1)), unquote(matcher.group(2)));
    return true;
  }

  private static String unquote(String value) {
    String trimmed = value.trim();
    if (trimmed.length() >= 2) {
      char first = trimmed.charAt(0);
      char last = trimmed.charAt(trimmed.length() - 1);
      if ((first == '\'' && last == '\'') || (first == '"' && last == '"')) {
        return trimmed.substring(1, trimmed.length() - 1);
      }
    }
    return trimmed;
  }

  private static final Pattern SET_STATEMENT_PATTERN =
      Pattern.compile("(?is)^SET\\s+(.+?)\\s*=\\s*(.+)$");

  interface SqlExecutionContext {

    TableConfig tableConfig();

    TableResult executeSql(String statement);
  }
}
