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

package com.bocom.rdss.core.streaming.launcher.entry;

import com.bocom.rdss.core.streaming.launcher.api.ConfigDrivenTableSqlJob;
import com.bocom.rdss.core.streaming.launcher.api.DataStreamJob;
import com.bocom.rdss.core.streaming.launcher.api.JobType;
import com.bocom.rdss.core.streaming.launcher.api.StreamParkJob;
import com.bocom.rdss.core.streaming.launcher.api.StreamTableSqlJob;
import com.bocom.rdss.core.streaming.launcher.api.TableSqlJob;
import com.bocom.rdss.core.streaming.launcher.context.DataStreamContext;
import com.bocom.rdss.core.streaming.launcher.context.DataStreamEnvConfig;
import com.bocom.rdss.core.streaming.launcher.context.JobLaunchSpec;
import com.bocom.rdss.core.streaming.launcher.context.LauncherConfigurationLoader;
import com.bocom.rdss.core.streaming.launcher.context.StreamTableSqlContext;
import com.bocom.rdss.core.streaming.launcher.context.StreamTableSqlEnvConfig;
import com.bocom.rdss.core.streaming.launcher.context.TableSqlContext;
import com.bocom.rdss.core.streaming.launcher.context.TableSqlEnvConfig;
import com.bocom.rdss.core.streaming.launcher.discovery.JobDiscovery;
import com.bocom.rdss.core.streaming.launcher.discovery.JobRegistry;
import com.bocom.rdss.core.streaming.launcher.runtime.DataStreamJobRuntime;
import com.bocom.rdss.core.streaming.launcher.runtime.StreamTableSqlJobRuntime;
import com.bocom.rdss.core.streaming.launcher.runtime.TableSqlJobRuntime;
import com.bocom.rdss.core.streaming.launcher.sql.TableSqlExecutor;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public final class UnifiedJobMain {

  private static final Logger LOG = LoggerFactory.getLogger(UnifiedJobMain.class);

  public static final String JOB_NAME_OPTION = "jobName";

  private UnifiedJobMain() {}

  public static void main(String[] args) throws Exception {
    run(args);
  }

  /**
   * 标准入口：
   *
   * <p>1. 只读取 --jobName，并按 stream/{jobName}/application.yaml 加载配置
   *
   * <p>2. 如果 job.type 是 datastream，则用 jobName 通过 SPI 查找业务入口类
   *
   * <p>3. 如果 job.type 是 flinksql，则统一使用内置 FlinkSQL 执行类
   */
  public static void run(String[] args) throws Exception {
    JobLaunchSpec launchSpec = LauncherConfigurationLoader.loadJobSpec(args);
    LOG.info("Loaded launch spec: jobName={}, jobType={}", launchSpec.jobName(), launchSpec.jobType());
    StreamParkJob job = resolveJob(launchSpec);
    dispatch(job, args);
  }

  public static void run(String[] args, JobRegistry registry) throws Exception {
    JobLaunchSpec launchSpec = LauncherConfigurationLoader.loadJobSpec(args);
    LOG.info("Loaded launch spec: jobName={}, jobType={}", launchSpec.jobName(), launchSpec.jobType());
    if (launchSpec.jobType() != JobType.TABLE && (registry == null || registry.isEmpty())) {
      throw new IllegalArgumentException("JobRegistry must not be null or empty");
    }
    StreamParkJob job = resolveJob(launchSpec, registry);
    dispatch(job, args);
  }

  private static StreamParkJob resolveJob(JobLaunchSpec launchSpec) {
    switch (launchSpec.jobType()) {
      case TABLE:
        return new ConfigDrivenTableSqlJob();
      case STREAMING:
      case STREAM_TABLE:
        return JobDiscovery.discoverRequired(launchSpec.jobName());
      default:
        throw new IllegalStateException("Unsupported job.type: " + launchSpec.jobType());
    }
  }

  private static StreamParkJob resolveJob(JobLaunchSpec launchSpec, JobRegistry registry) {
    switch (launchSpec.jobType()) {
      case TABLE:
        return new ConfigDrivenTableSqlJob();
      case STREAMING:
      case STREAM_TABLE:
        return registry.getRequired(launchSpec.jobName());
      default:
        throw new IllegalStateException("Unsupported job.type: " + launchSpec.jobType());
    }
  }

  private static void dispatch(StreamParkJob job, String[] args) throws Exception {
    LOG.info("Dispatching job: name={}, type={}, class={}", job.flinkJobName(), job.jobType(), job.getClass().getName());
    switch (job.jobType()) {
      case STREAMING:
        runStreaming((DataStreamJob) job, args);
        break;
      case TABLE:
        runTable((TableSqlJob) job, args);
        break;
      case STREAM_TABLE:
        runStreamTable((StreamTableSqlJob) job, args);
        break;
      default:
        throw new IllegalStateException("Unsupported job type: " + job.jobType());
    }
  }

  private static void runStreaming(DataStreamJob job, String[] args) throws Exception {
    // Streaming 作业：只初始化 StreamExecutionEnvironment，然后交给业务 handle() 构图。
    LOG.info("Starting DataStream job lifecycle: {}", job.flinkJobName());
    DataStreamEnvConfig envConfig = new DataStreamEnvConfig(args, job.config());
    DataStreamContext context = new DataStreamContext(envConfig);
    DataStreamJobRuntime runtime = new DataStreamJobRuntime(context);
    try {
      job.init(runtime);
      job.handle(runtime);
      context.start();
      LOG.info("DataStream job finished: {}", job.flinkJobName());
    } finally {
      job.destroy(runtime);
      LOG.info("Destroyed DataStream job lifecycle: {}", job.flinkJobName());
    }
  }

  private static void runTable(TableSqlJob job, String[] args) throws Exception {
    // Table 作业：初始化 TableEnvironment，适合纯 SQL / Table API 场景。
    LOG.info("Starting Table SQL job lifecycle: {}", job.flinkJobName());
    TableSqlEnvConfig envConfig = new TableSqlEnvConfig(args, job.config());
    TableSqlContext context = new TableSqlContext(envConfig);
    TableSqlJobRuntime runtime = new TableSqlJobRuntime(context);
    try {
      job.init(runtime);
      if (job.autoExecuteSqlFiles()) {
        TableSqlExecutor.executeDiscoveredSql(runtime);
      }
      job.handle(runtime);
      context.start();
      LOG.info("Table SQL job finished: {}", job.flinkJobName());
    } finally {
      job.destroy(runtime);
      LOG.info("Destroyed Table SQL job lifecycle: {}", job.flinkJobName());
    }
  }

  private static void runStreamTable(StreamTableSqlJob job, String[] args) throws Exception {
    // StreamTable 作业：同时初始化 DataStream 和 Table 两套上下文，适合流表混合编程。
    LOG.info("Starting StreamTable SQL job lifecycle: {}", job.flinkJobName());
    StreamTableSqlEnvConfig envConfig =
        new StreamTableSqlEnvConfig(args, job.configStream(), job.configTable());
    StreamTableSqlContext context = new StreamTableSqlContext(envConfig);
    StreamTableSqlJobRuntime runtime = new StreamTableSqlJobRuntime(context);
    try {
      job.init(runtime);
      job.handle(runtime);
      context.start(null);
      LOG.info("StreamTable SQL job finished: {}", job.flinkJobName());
    } finally {
      job.destroy(runtime);
      LOG.info("Destroyed StreamTable SQL job lifecycle: {}", job.flinkJobName());
    }
  }
}
