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

import com.bocom.rdss.core.streaming.launcher.connector.SinkFactory;
import com.bocom.rdss.core.streaming.launcher.connector.SourceFactory;

import org.apache.flink.api.common.ExecutionConfig;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.JobExecutionResult;
import org.apache.flink.api.connector.source.Source;
import org.apache.flink.api.java.utils.ParameterTool;
import org.apache.flink.streaming.api.datastream.DataStreamSource;
import org.apache.flink.streaming.api.functions.source.SourceFunction;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Objects;

/**
 * launcher 模块内置的 Java 版 DataStreamContext。
 *
 * <p>它包装 Flink 通过 {@link StreamExecutionEnvironment#getExecutionEnvironment} 创建的环境，确保
 * YARN Application 等部署模式可以使用 Flink 注入的上下文 executor。
 */
public class DataStreamJobContext {

  private static final Logger LOG = LoggerFactory.getLogger(DataStreamJobContext.class);

  private final StreamExecutionEnvironment env;
  private final ParameterTool parameter;
  private final SourceFactory source;
  private final SinkFactory sink;

  public DataStreamJobContext(DataStreamEnvConfig config) {
    this(LauncherConfigurationLoader.loadStreaming(config.args()), config.conf());
  }

  protected DataStreamJobContext(
      LauncherConfiguration configuration, DataStreamEnvConfigFunction configFunction) {
    this.env = StreamExecutionEnvironment.getExecutionEnvironment(configuration.flinkConfiguration());
    this.parameter = configuration.runtimeParameters();
    this.source = new SourceFactory(configuration.connectorConfiguration());
    this.sink = new SinkFactory(configuration.connectorConfiguration());
    try {
      if (configFunction != null) {
        configFunction.configuration(env, parameter);
      }
    } catch (Exception e) {
      throw new IllegalStateException("Failed to configure streaming environment", e);
    }
    env.getConfig().setGlobalJobParameters(parameter);
  }

  public StreamExecutionEnvironment streamExecutionEnvironment() {
    return env;
  }

  public StreamExecutionEnvironment unwrap() {
    return env;
  }

  public ParameterTool parameter() {
    return parameter;
  }

  public ExecutionConfig getConfig() {
    return env.getConfig();
  }

  public SourceFactory source() {
    return source;
  }

  public SinkFactory sink() {
    return sink;
  }

  @SafeVarargs
  public final <OUT> DataStreamSource<OUT> fromElements(OUT... data) {
    return env.fromElements(data);
  }

  public <OUT> DataStreamSource<OUT> addSource(SourceFunction<OUT> function) {
    return env.addSource(function);
  }

  public <OUT> DataStreamSource<OUT> addSource(SourceFunction<OUT> function, String sourceName) {
    return env.addSource(function, sourceName);
  }

  public <OUT> DataStreamSource<OUT> fromSource(
      Source<OUT, ?, ?> source, WatermarkStrategy<OUT> timestampsAndWatermarks, String sourceName) {
    return env.fromSource(source, timestampsAndWatermarks, sourceName);
  }

  public JobExecutionResult start() throws Exception {
    return start(null);
  }

  public JobExecutionResult start(String jobName) throws Exception {
    String appName = LauncherConfigurationLoader.resolveAppName(parameter, jobName);
    if (appName == null || appName.trim().isEmpty()) {
      appName = StreamExecutionEnvironment.DEFAULT_JOB_NAME;
    }
    LOG.info("Submitting Flink DataStream application: {}", appName);
    return env.execute(appName);
  }

  protected ParameterTool requireParameter() {
    return Objects.requireNonNull(parameter, "parameter must not be null");
  }
}
