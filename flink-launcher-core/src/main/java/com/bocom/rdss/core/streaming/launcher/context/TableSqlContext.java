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

package com.bocom.rdss.core.streaming.launcher.context;

import com.bocom.rdss.core.streaming.launcher.sql.TableSqlExecutor;

import org.apache.flink.api.common.JobExecutionResult;
import org.apache.flink.api.java.utils.ParameterTool;
import org.apache.flink.table.api.EnvironmentSettings;
import org.apache.flink.table.api.StatementSet;
import org.apache.flink.table.api.Table;
import org.apache.flink.table.api.TableConfig;
import org.apache.flink.table.api.TableEnvironment;
import org.apache.flink.table.api.TableResult;

/**
 * launcher 模块内置的 Java 版 TableSqlContext。
 *
 * <p>这里采用组合而不是继承，保留常用快捷方法，同时允许业务侧通过 `tableEnv()` 获取原生 TableEnvironment。
 */
public class TableSqlContext {

  private final ParameterTool parameter;
  private final TableEnvironment tableEnvironment;

  public TableSqlContext(TableSqlEnvConfig config) {
    LauncherConfiguration configuration = LauncherConfigurationLoader.loadTable(config.args());
    this.parameter = configuration.runtimeParameters();
    EnvironmentSettings settings =
        LauncherConfigurationLoader.createStreamingSettings(configuration);
    this.tableEnvironment = TableEnvironment.create(settings);
    LauncherConfigurationLoader.configureTableEnvironment(
        this.tableEnvironment,
        configuration,
        config.conf(),
        "Failed to configure table environment");
  }

  public ParameterTool parameter() {
    return parameter;
  }

  public TableEnvironment tableEnv() {
    return tableEnvironment;
  }

  public TableConfig tableConfig() {
    return tableEnvironment.getConfig();
  }

  public TableResult executeSql(String statement) {
    return tableEnvironment.executeSql(statement);
  }

  public Table sqlQuery(String query) {
    return tableEnvironment.sqlQuery(loadSqlQueryIfNecessary(query));
  }

  public StatementSet createStatementSet() {
    return tableEnvironment.createStatementSet();
  }

  public void createTemporaryView(String path, Table table) {
    tableEnvironment.createTemporaryView(path, table);
  }

  public JobExecutionResult start() {
    // 纯 SQL 作业通常通过 executeSql / StatementSet 在业务侧主动触发执行，这里保持和原始
    // StreamPark TableSqlContext 一样的轻量行为，不额外再提交一次。
    return null;
  }

  private String loadSqlQueryIfNecessary(String query) {
    if (!TableSqlExecutor.isSqlPath(query)) {
      return query;
    }
    try {
      return TableSqlExecutor.loadJobSql(query, parameter);
    } catch (Exception e) {
      throw new IllegalArgumentException("Failed to load SQL query: " + query, e);
    }
  }
}
