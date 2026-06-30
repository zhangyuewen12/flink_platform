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
import com.bocom.rdss.core.streaming.launcher.table.BeanSchemaBuilder;

import org.apache.flink.api.common.JobExecutionResult;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.table.api.EnvironmentSettings;
import org.apache.flink.table.api.Schema;
import org.apache.flink.table.api.Table;
import org.apache.flink.table.api.TableConfig;
import org.apache.flink.table.api.TableResult;
import org.apache.flink.table.api.bridge.java.StreamStatementSet;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;
import org.apache.flink.table.connector.ChangelogMode;
import org.apache.flink.table.types.AbstractDataType;
import org.apache.flink.types.Row;

import java.util.Optional;

/**
 * launcher 模块内置的 Java 版 StreamTableSqlContext。
 *
 * <p>它在本地 Java DataStreamContext 之上组合 StreamTableEnvironment，并保留“只有真的转成 DataStream 才统一
 * execute”这一点，尽量贴近 StreamPark 原有行为。
 */
public class StreamTableJobContext extends DataStreamJobContext {

  public static final String VIEW_FIELD_NAME_CONVERSION_ENABLED =
      "table.view.field-name-conversion.enabled";
  public static final String VIEW_FIELD_NAME_CONVERSION = "table.view.field-name-conversion";

  private final StreamTableEnvironment streamTableEnvironment;
  private boolean convertedToDataStream;

  public StreamTableJobContext(StreamTableSqlEnvConfig config) {
    this(
        LauncherConfigurationLoader.loadStreamTable(config.args()),
        config.streamConfig(),
        config.tableConfig());
  }

  private StreamTableJobContext(
      LauncherConfiguration configuration,
      DataStreamEnvConfigFunction streamConfig,
      TableSqlEnvConfigFunction tableConfig) {
    super(configuration, streamConfig);
    EnvironmentSettings settings =
        LauncherConfigurationLoader.createStreamingSettings(configuration);
    this.streamTableEnvironment = StreamTableEnvironment.create(streamExecutionEnvironment(), settings);
    LauncherConfigurationLoader.configureTableEnvironment(
        this.streamTableEnvironment,
        configuration,
        tableConfig,
        "Failed to configure stream table environment");
  }

  public StreamTableEnvironment streamTableEnv() {
    return streamTableEnvironment;
  }

  public DataStreamJobContext streamEnv() {
    return this;
  }

  public TableConfig tableConfig() {
    return streamTableEnvironment.getConfig();
  }

  public <T> Table fromDataStream(DataStream<T> dataStream) {
    Optional<Schema> schema = convertedBeanSchema(dataStream, fieldNameConversionEnabled());
    if (schema.isPresent()) {
      return streamTableEnvironment.fromDataStream(dataStream, schema.get());
    }
    return streamTableEnvironment.fromDataStream(dataStream);
  }

  public <T> Table fromDataStream(DataStream<T> dataStream, boolean convertFieldNames) {
    Optional<Schema> schema = convertedBeanSchema(dataStream, convertFieldNames);
    if (schema.isPresent()) {
      return streamTableEnvironment.fromDataStream(dataStream, schema.get());
    }
    return streamTableEnvironment.fromDataStream(dataStream);
  }

  public <T> Table fromDataStream(DataStream<T> dataStream, Schema schema) {
    return streamTableEnvironment.fromDataStream(dataStream, schema);
  }

  public Table fromChangelogStream(DataStream<Row> dataStream) {
    return streamTableEnvironment.fromChangelogStream(dataStream);
  }

  public Table fromChangelogStream(
      DataStream<Row> dataStream, Schema schema, ChangelogMode changelogMode) {
    return streamTableEnvironment.fromChangelogStream(dataStream, schema, changelogMode);
  }

  public <T> void createTemporaryView(String path, DataStream<T> dataStream) {
    Optional<Schema> schema = convertedBeanSchema(dataStream, fieldNameConversionEnabled());
    if (schema.isPresent()) {
      streamTableEnvironment.createTemporaryView(path, dataStream, schema.get());
      return;
    }
    streamTableEnvironment.createTemporaryView(path, dataStream);
  }

  public <T> void createTemporaryView(
      String path, DataStream<T> dataStream, boolean convertFieldNames) {
    Optional<Schema> schema = convertedBeanSchema(dataStream, convertFieldNames);
    if (schema.isPresent()) {
      streamTableEnvironment.createTemporaryView(path, dataStream, schema.get());
      return;
    }
    streamTableEnvironment.createTemporaryView(path, dataStream);
  }

  public <T> void createTemporaryView(String path, DataStream<T> dataStream, Schema schema) {
    streamTableEnvironment.createTemporaryView(path, dataStream, schema);
  }

  public void createTemporaryView(String path, Table table) {
    streamTableEnvironment.createTemporaryView(path, table);
  }

  public Table sqlQuery(String query) {
    return streamTableEnvironment.sqlQuery(loadSqlQueryIfNecessary(query));
  }

  public TableResult executeSql(String statement) {
    return streamTableEnvironment.executeSql(statement);
  }

  public StreamStatementSet createStatementSet() {
    return streamTableEnvironment.createStatementSet();
  }

  public DataStream<Row> toDataStream(Table table) {
    convertedToDataStream = true;
    return streamTableEnvironment.toDataStream(table);
  }

  public <T> DataStream<T> toDataStream(Table table, Class<T> targetClass) {
    convertedToDataStream = true;
    return streamTableEnvironment.toDataStream(table, targetClass);
  }

  public <T> DataStream<T> toDataStream(Table table, AbstractDataType<?> targetType) {
    convertedToDataStream = true;
    return streamTableEnvironment.toDataStream(table, targetType);
  }

  public DataStream<Row> toChangelogStream(Table table) {
    convertedToDataStream = true;
    return streamTableEnvironment.toChangelogStream(table);
  }

  public DataStream<Row> toChangelogStream(
      Table table, Schema schema, ChangelogMode changelogMode) {
    convertedToDataStream = true;
    return streamTableEnvironment.toChangelogStream(table, schema, changelogMode);
  }

  public <T> DataStream<Tuple2<Boolean, T>> toRetractStream(Table table, Class<T> targetClass) {
    convertedToDataStream = true;
    return streamTableEnvironment.toRetractStream(table, targetClass);
  }

  public <T> DataStream<Tuple2<Boolean, T>> toRetractStream(
      Table table, TypeInformation<T> targetType) {
    convertedToDataStream = true;
    return streamTableEnvironment.toRetractStream(table, targetType);
  }

  @Override
  public JobExecutionResult start() throws Exception {
    return start(null);
  }

  public JobExecutionResult start(String jobName) throws Exception {
    if (!convertedToDataStream) {
      return null;
    }
    return super.start(jobName);
  }

  private String loadSqlQueryIfNecessary(String query) {
    if (!TableSqlExecutor.isSqlPath(query)) {
      return query;
    }
    try {
      return TableSqlExecutor.loadJobSql(query, parameter());
    } catch (Exception e) {
      throw new IllegalArgumentException("Failed to load SQL query: " + query, e);
    }
  }

  private <T> Optional<Schema> convertedBeanSchema(
      DataStream<T> dataStream, boolean convertFieldNames) {
    if (!convertFieldNames) {
      return Optional.empty();
    }
    return BeanSchemaBuilder.upperSnakeSchema(dataStream.getType());
  }

  private boolean fieldNameConversionEnabled() {
    return parameter().getBoolean(VIEW_FIELD_NAME_CONVERSION_ENABLED, false)
        || parameter().getBoolean(VIEW_FIELD_NAME_CONVERSION, false);
  }
}
